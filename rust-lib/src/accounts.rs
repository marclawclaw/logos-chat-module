//! The accounts this module runs, side by side over one delivery node.
//!
//! The primary account is the one every module has, whose files sit directly in
//! the instance directory. The others are made by `create_account`: a kept one
//! has a directory of its own, `accounts/<address>`, which is also the record
//! that it exists; a temporary one lives in memory and leaves no file. They
//! share no key material, no store and no client, only what [`Wiring`] holds.

use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::thread::{self, JoinHandle};

use account_log::Ed25519SigningKey;
use components::HttpAuthClient;
use crossbeam_channel::{Receiver, Sender};
use logos_account::{Account, AccountAddr};
use rusqlite::Connection;

use crate::actions::{self, CoreError, InitError, IDENTITY_DB};
use crate::backup;
use crate::catch_up::{CatchUp, Feed, Live};
use crate::delivery::{Held, Node, SdkDelivery, SdkPublisher, Sent, Subscriber, Subscribes};
use crate::delivery_module::MessageReceivedEvent;
use crate::devices::{self, Devices};
use crate::inbound::{self, Consumer};
use crate::module::{with_node, Client};
use crate::persistence::{self, AppState};
use crate::privacy::{Entered, Presence, Scope};
use crate::reports::Reports;
use crate::routes::{Inbox, Routes};
use crate::store_key::{self, StoreKey};
use crate::AccountInfo;

// ── Conversation handles ─────────────────────────────────────────────────────

/// How callers name a conversation: `<account>.<convo_id>` for an account other
/// than the primary, so that two accounts in one conversation don't collide, and
/// libchat's own id for the primary's. Parsed where a call comes in and written
/// where an event goes out ([`ChatAccount::handle`]); between the two a
/// conversation is an account and libchat's id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ConvoHandle {
    /// `None` for the primary account.
    pub account: Option<AccountAddr>,
    pub convo_id: String,
}

impl From<String> for ConvoHandle {
    /// What does not lead with an address is an id of the primary's: libchat's
    /// ids are hex, so none holds a `.`.
    fn from(handle: String) -> Self {
        match handle.split_once('.') {
            Some((account, convo_id)) if account.parse::<AccountAddr>().is_ok() => Self {
                account: account.parse().ok(),
                convo_id: convo_id.to_owned(),
            },
            _ => Self {
                account: None,
                convo_id: handle,
            },
        }
    }
}

impl fmt::Display for ConvoHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.account {
            Some(account) => write!(f, "{account}.{}", self.convo_id),
            None => f.write_str(&self.convo_id),
        }
    }
}

// ── An account ───────────────────────────────────────────────────────────────

/// Where an account keeps its state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Home {
    /// The instance directory, which holds more than this account.
    Primary(PathBuf),
    /// A directory of the account's own.
    Kept(PathBuf),
    /// Nowhere: the account is temporary.
    Memory,
}

impl Home {
    /// The directory the account's databases go in, `None` for a temporary one.
    pub(crate) fn dir(&self) -> Option<&Path> {
        match self {
            Home::Primary(dir) | Home::Kept(dir) => Some(dir),
            Home::Memory => None,
        }
    }

    pub(crate) fn scope(&self) -> Scope {
        match self {
            Home::Primary(_) | Home::Kept(_) => Scope::Kept,
            Home::Memory => Scope::Temporary,
        }
    }

    /// Opens the account's `chat.db`.
    pub(crate) fn open_chat_db(&self, key: &StoreKey) -> Result<Connection, InitError> {
        match self.dir() {
            Some(dir) => persistence::open(&dir.join(CHAT_DB), key.as_str()),
            None => persistence::open_in_memory(),
        }
        .map_err(|e| InitError::Internal(format!("open {CHAT_DB} failed: {e}")))
    }
}

const CHAT_DB: &str = "chat.db";

/// Where a directory keeps an account's databases while others take their place.
const REPLACED: &str = ".replaced";

/// Moves the databases of one account, and the files SQLite keeps beside them, from
/// one directory to another.
fn move_databases(from: &Path, to: &Path) -> io::Result<()> {
    fs::create_dir_all(to)?;
    // `chat.db` goes last, so that where it is, the rest is too.
    for db in [IDENTITY_DB, CHAT_DB] {
        for suffix in ["-wal", "-shm", "-journal", ""] {
            let name = format!("{db}{suffix}");
            match fs::rename(from.join(&name), to.join(&name)) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
        }
    }
    Ok(())
}

/// Completes a [`replace`] that was cut short: the new databases stay if they got to
/// `dir`, and the old ones come back otherwise.
pub(crate) fn finish_replacing(dir: &Path) -> Result<(), InitError> {
    let replaced = dir.join(REPLACED);
    if !replaced.exists() {
        return Ok(());
    }
    let finished = match dir.join(CHAT_DB).exists() {
        true => Ok(()),
        false => move_databases(&replaced, dir),
    };
    finished
        .and_then(|()| fs::remove_dir_all(&replaced))
        .map_err(|e| InitError::Internal(format!("clearing {} failed: {e}", replaced.display())))
}

/// Makes the databases in `dir` ready to be opened with `key`, whatever was cut short
/// and however old they are.
pub(crate) fn make_ready(dir: &Path, key: &StoreKey) -> Result<(), InitError> {
    finish_replacing(dir)?;
    for db in [IDENTITY_DB, CHAT_DB] {
        store_key::adopt(&dir.join(db), &store_key::guessable(dir), key)
            .map_err(|e| InitError::Internal(format!("encrypting {db} failed: {e}")))?;
    }
    Ok(())
}

/// An account's client and the workers on it (client lock).
pub(crate) struct AccountState {
    pub client: Client,
    /// The account's key, which `set_display_name` publishes under.
    pub account: Account<HttpAuthClient>,
    /// The account logs, for reading a peer's.
    pub registry: HttpAuthClient,
    /// Event consumer worker handle. Drains the client's `Receiver<Event>`; it
    /// exits once the client is dropped and the event sender disconnects.
    pub event_thread: Option<JoinHandle<()>>,
    /// Asks Store for what was missed. Exits once the subscriptions are closed.
    pub catch_up_thread: Option<JoinHandle<()>>,
    /// What the client publishes and subscribes through.
    pub publisher: SdkPublisher,
}

/// An account's conversations, for the read methods (display lock). Mutated
/// after each libchat op and by the client-free mutators, emptied when the
/// account ends.
#[derive(Default)]
pub(crate) struct Display {
    pub state: AppState,
    /// `chat.db`, which holds `state` and the messages (see `persistence`).
    /// `None` once the account ended.
    pub chat_db: Option<Connection>,
    /// The account's own name, as its log last published it, so the account's
    /// own address is never read back from the registry.
    pub own_name: String,
    /// The computers that run the account.
    pub devices: Devices,
}

/// An account this module runs.
pub(crate) struct ChatAccount {
    /// The address (libchat `ChatClient::addr`) a peer needs to open a DirectV1
    /// conversation with this account.
    pub address: AccountAddr,
    pub home: Home,
    /// `None` once the account ended.
    state: Mutex<Option<AccountState>>,
    display: Mutex<Display>,
    /// Held from sending a message until it is recorded.
    sending: Mutex<()>,
    /// Held by a temporary account.
    _presence: Option<Presence>,
}

impl ChatAccount {
    pub(crate) fn new(
        address: AccountAddr,
        home: Home,
        state: Option<AccountState>,
        display: Display,
    ) -> Self {
        Self {
            _presence: (home == Home::Memory).then(Presence::new),
            address,
            home,
            state: Mutex::new(state),
            display: Mutex::new(display),
            sending: Mutex::new(()),
        }
    }

    pub(crate) fn is_primary(&self) -> bool {
        matches!(self.home, Home::Primary(_))
    }

    pub(crate) fn scope(&self) -> Scope {
        self.home.scope()
    }

    /// `convo_id` as callers name it, a [`ConvoHandle`] written out.
    pub(crate) fn handle(&self, convo_id: &str) -> String {
        ConvoHandle {
            account: (!self.is_primary()).then(|| self.address.clone()),
            convo_id: convo_id.to_owned(),
        }
        .to_string()
    }

    /// Run `f` with the libchat client under the client lock.
    pub(crate) fn with_client<R>(&self, f: impl FnOnce(&mut Client) -> R) -> Result<R, CoreError> {
        self.with_state(|state| f(&mut state.client))
    }

    /// Run `f` with the account's state under the client lock, mapping an ended
    /// account and the unreachable poisoned lock to a [`CoreError`].
    pub(crate) fn with_state<R>(
        &self,
        f: impl FnOnce(&mut AccountState) -> R,
    ) -> Result<R, CoreError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| CoreError::Internal("account lock poisoned".into()))?;
        state.as_mut().map(f).ok_or(CoreError::NotInit)
    }

    /// Waits for the message another thread is sending to be recorded, and has the
    /// next one wait for the guard. What becomes of a message can be known before
    /// that, and is recorded after it. Taken before the account's other locks.
    pub(crate) fn lock_sends(&self) -> MutexGuard<'_, ()> {
        self.sending.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Read the display state. `panic = "abort"` makes lock poisoning
    /// unreachable; the `into_inner` recovery is a belt-and-braces no-op rather
    /// than a panic.
    pub(crate) fn with_display<R>(&self, f: impl FnOnce(&Display) -> R) -> R {
        f(&self.display.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// Mutate the display state. See [`Self::with_display`] on poisoning.
    pub(crate) fn with_display_mut<R>(&self, f: impl FnOnce(&mut Display) -> R) -> R {
        f(&mut self.display.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// Ends the account: its client and workers stop, its topics go and its
    /// databases close. Takes no lock while it waits for a worker, as a worker
    /// may be waiting for that lock. Ending it again does nothing.
    fn end(&self, topics: Topics) {
        let _scope = self.scope().enter();
        let taken = match self.state.lock() {
            Ok(mut state) => state.take(),
            Err(_) => None,
        };
        let Some(state) = taken else { return };
        // Drop the client so its worker stops and its event sender disconnects; the
        // event consumer then ends its loop and can be joined.
        drop(state.client);
        state.publisher.subscriber.subscribes.close();
        for thread in [state.event_thread, state.catch_up_thread] {
            if let Some(Err(_)) = thread.map(JoinHandle::join) {
                tracing::error!("a worker of an account panicked");
            }
        }
        // Last, since the client's worker subscribed topics until it stopped.
        if topics == Topics::Unsubscribe {
            state.publisher.leave();
        }
        self.with_display_mut(|d| *d = Display::default());
    }

    fn info(&self) -> AccountInfo {
        AccountInfo {
            address: self.address.to_string(),
            display_name: self.with_display(|d| d.own_name.clone()),
            primary: self.is_primary(),
            temporary: self.home == Home::Memory,
            device_removed: self.with_display(|d| d.devices.is_removed()),
            error: None,
        }
    }
}

/// What becomes of an ended account's topics on the node, which outlives it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Topics {
    Unsubscribe,
    /// The account comes back, so they stay.
    Leave,
}

// ── Starting one ─────────────────────────────────────────────────────────────

/// What every account shares, and starting one takes: the delivery node, its
/// bridge and the contact registry.
#[derive(Clone)]
pub(crate) struct Wiring {
    /// The instance directory the host assigned.
    pub instance_dir: PathBuf,
    /// Of every database in it.
    pub key: StoreKey,
    pub registry_url: String,
    node: Arc<dyn Node>,
    pub routes: Routes,
    subscribes: Subscribes,
    subscribe_tx: Sender<(Subscriber, String)>,
    accepted_tx: Sender<(String, Sent)>,
    fetched_tx: Sender<MessageReceivedEvent>,
    /// What the accounts publish before the node has started.
    held: Held,
    /// Whether the node hears, which the bridge says.
    pub live: Live,
}

/// The bridge's ends of [`Wiring`]'s channels.
pub(crate) struct BridgeEnds {
    pub subscribe_rx: Receiver<(Subscriber, String)>,
    pub accepted_rx: Receiver<(String, Sent)>,
    pub fetched_rx: Receiver<MessageReceivedEvent>,
    pub held: Held,
}

impl Wiring {
    /// The subscribe channel carries the subscriptions the cores make before the
    /// node has started to the bridge, which forwards them to delivery_module once
    /// it has. The accepted channel carries the message hash of each send
    /// delivery_module accepted, which the bridge matches against the outcomes it
    /// reports. The fetched channel carries what a fetch found in Store to the
    /// bridge, which routes it like a live message. What is held goes out through
    /// the bridge too.
    pub(crate) fn new(
        instance_dir: PathBuf,
        key: StoreKey,
        registry_url: String,
        node: Arc<dyn Node>,
    ) -> (Self, BridgeEnds) {
        let (subscribe_tx, subscribe_rx) = crossbeam_channel::unbounded();
        let (accepted_tx, accepted_rx) = crossbeam_channel::unbounded();
        let (fetched_tx, fetched_rx) = crossbeam_channel::unbounded();
        let held = Held::default();
        (
            Self {
                instance_dir,
                key,
                registry_url,
                node,
                routes: Routes::default(),
                subscribes: Subscribes::default(),
                subscribe_tx,
                accepted_tx,
                fetched_tx,
                held: held.clone(),
                live: Live::default(),
            },
            BridgeEnds {
                subscribe_rx,
                accepted_rx,
                fetched_rx,
                held,
            },
        )
    }

    /// The transport of one account's client, and a handle on its outbound half.
    /// Its inbound channel is fed by the routes, its reports channel with what
    /// becomes of each send of its own (via `Transport::delivery_reports`). What
    /// its event consumer has to hand to the client itself goes to `feeds`.
    pub(crate) fn transport(
        &self,
        scope: Scope,
        feeds: Sender<Feed>,
    ) -> (SdkDelivery, SdkPublisher) {
        let (inbound_tx, inbound_rx) = crossbeam_channel::unbounded();
        let (reports_tx, reports_rx) = crossbeam_channel::unbounded();
        let publisher = SdkPublisher {
            subscriber: Subscriber {
                node: self.node.clone(),
                routes: self.routes.clone(),
                subscribes: self.subscribes.for_account(),
                scope,
            },
            subscribe_tx: self.subscribe_tx.clone(),
            inbox: Inbox::new(inbound_tx, feeds, scope),
            accepted_tx: self.accepted_tx.clone(),
            reports: Reports::new(reports_tx, scope),
            fetched_tx: self.fetched_tx.clone(),
            held: self.held.clone(),
            sends: Arc::<AtomicU64>::default(),
            dropped: Arc::default(),
        };
        (
            SdkDelivery::new(inbound_rx, reports_rx, publisher.clone()),
            publisher,
        )
    }

    fn accounts_dir(&self) -> PathBuf {
        self.instance_dir.join("accounts")
    }
}

/// Starts the account at `home`, whose `chat_db` is open, without listing it.
pub(crate) fn start(
    wiring: &Wiring,
    home: Home,
    chat_db: Connection,
) -> Result<Arc<ChatAccount>, InitError> {
    let _scope = home.scope().enter();
    let (feeds_tx, feeds_rx) = crossbeam_channel::unbounded();
    let (account, events) = actions::open_account(wiring, home, chat_db, feeds_tx.clone())?;
    let account = Arc::new(account);
    let has_new_address = Arc::<AtomicBool>::default();
    // The state is there: nothing else holds the account yet to end it.
    let _ = account.with_state(|state| {
        let publisher = &state.publisher;
        let consumer = Consumer {
            account: account.clone(),
            events,
            inbox: publisher.inbox.clone(),
            subscribes: publisher.subscriber.subscribes.clone(),
            reports: publisher.reports.clone(),
            has_new_address: has_new_address.clone(),
        };
        let catch_up = CatchUp {
            account: account.clone(),
            publisher: publisher.clone(),
            live: wiring.live.clone(),
            feeds: feeds_tx,
            has_new_address,
        };
        state.event_thread = Some(inbound::spawn_events(consumer, feeds_rx));
        state.catch_up_thread = Some(catch_up.spawn());
    });
    Ok(account)
}

// ── The accounts that run ────────────────────────────────────────────────────

#[derive(Default)]
struct Directory {
    running: Vec<Arc<ChatAccount>>,
    /// Accounts on disk that did not start, and why.
    failed: Vec<(AccountAddr, String)>,
}

static DIRECTORY: RwLock<Directory> = RwLock::new(Directory {
    running: Vec::new(),
    failed: Vec::new(),
});

/// Held for a lookup only, never while another lock is taken.
fn directory() -> RwLockReadGuard<'static, Directory> {
    DIRECTORY.read().unwrap_or_else(|e| e.into_inner())
}

fn directory_mut() -> RwLockWriteGuard<'static, Directory> {
    DIRECTORY.write().unwrap_or_else(|e| e.into_inner())
}

/// A running account, for one call: its [`Scope`] holds until this is dropped.
pub(crate) struct InUse {
    account: Arc<ChatAccount>,
    _scope: Entered,
}

impl std::ops::Deref for InUse {
    type Target = ChatAccount;

    fn deref(&self) -> &ChatAccount {
        &self.account
    }
}

impl From<Arc<ChatAccount>> for InUse {
    fn from(account: Arc<ChatAccount>) -> Self {
        Self {
            _scope: account.scope().enter(),
            account,
        }
    }
}

/// The account at `address`, or the primary one for `None`.
pub(crate) fn find(address: Option<&AccountAddr>) -> Result<InUse, CoreError> {
    let directory = directory();
    let mut running = directory.running.iter();
    match address {
        None => running.find(|a| a.is_primary()),
        Some(address) => running.find(|a| a.address == *address),
    }
    .map(|account| InUse::from(account.clone()))
    .ok_or(match directory.running.is_empty() {
        true => CoreError::NotInit,
        false => CoreError::NoAccount,
    })
}

/// The account the caller named as `address`.
pub(crate) fn find_named(address: &str) -> Result<InUse, CoreError> {
    let address = AccountAddr::from_str(address).map_err(|_| CoreError::NoAccount)?;
    find(Some(&address))
}

/// Every running account.
pub(crate) fn running() -> Vec<Arc<ChatAccount>> {
    directory().running.clone()
}

/// Ends an account that started but was not listed, for an init that failed.
pub(crate) fn abandon(account: &ChatAccount) {
    account.end(Topics::Leave);
}

/// Lists a started account among the running ones.
pub(crate) fn add(account: Arc<ChatAccount>) {
    let mut directory = directory_mut();
    directory
        .failed
        .retain(|(addr, _)| *addr != account.address);
    directory.running.push(account);
}

/// Every account there is: the primary one first, then the order they started.
pub(crate) fn list() -> Vec<AccountInfo> {
    let failed: Vec<AccountInfo> = directory()
        .failed
        .iter()
        .map(|(address, reason)| AccountInfo {
            address: address.to_string(),
            display_name: String::new(),
            primary: false,
            temporary: false,
            device_removed: false,
            error: Some(reason.clone()),
        })
        .collect();
    running().iter().map(|a| a.info()).chain(failed).collect()
}

/// Makes an account with a new key, named `name` unless that is empty, and
/// starts it. Nothing of one that fails to start is kept. Returns its address.
pub(crate) fn create(wiring: &Wiring, name: &str, temporary: bool) -> Result<String, CoreError> {
    if !name.is_empty() {
        crate::display_name::validate(name)?;
    }
    let signing_key = Ed25519SigningKey::generate();
    let home = match temporary {
        true => Home::Memory,
        false => {
            let address = AccountAddr::from(&signing_key.verifying_key());
            Home::Kept(wiring.accounts_dir().join(address.to_string()))
        }
    };
    let _scope = home.scope().enter();
    // Outlives the client this may have to stop again.
    let _presence = temporary.then(Presence::new);
    let made = make(wiring, &home, &signing_key, name);
    if made.is_err() {
        if let Home::Kept(dir) = &home {
            // Left behind, it would start at the next init as an account the
            // caller was told does not exist.
            if let Err(e) = erase(dir) {
                tracing::error!("{e}");
            }
        }
    }
    let account = made?;
    let address = account.address.to_string();
    add(account);
    tracing::info!("created an account");
    crate::emit_accounts_changed();
    Ok(address)
}

fn make(
    wiring: &Wiring,
    home: &Home,
    signing_key: &Ed25519SigningKey,
    name: &str,
) -> Result<Arc<ChatAccount>, CoreError> {
    if let Some(dir) = home.dir() {
        fs::create_dir_all(dir)
            .map_err(|e| CoreError::Internal(format!("cannot create {}: {e}", dir.display())))?;
    }
    let chat_db = home.open_chat_db(&wiring.key)?;
    persistence::save_account_seed(&chat_db, &signing_key.seed())?;
    let account = start(wiring, home.clone(), chat_db)?;
    if !name.is_empty() {
        if let Err(e) = actions::set_display_name(&account, name) {
            account.end(Topics::Unsubscribe);
            return Err(e);
        }
    }
    Ok(account)
}

/// Ends the account at `address` and erases what it kept on disk. The primary
/// one cannot be removed.
pub(crate) fn remove(wiring: &Wiring, address: &str) -> Result<(), CoreError> {
    if let Ok(account) = find_named(address) {
        if matches!(account.home, Home::Kept(_)) {
            if let Err(e) = devices::give_up_own(&account) {
                // Another computer can still do it.
                tracing::warn!("taking this computer off the account failed: {e}");
            }
        }
    }
    let address = AccountAddr::from_str(address).map_err(|_| CoreError::NoAccount)?;
    let dir = {
        let mut directory = directory_mut();
        if let Some(at) = directory.running.iter().position(|a| a.address == address) {
            if directory.running[at].is_primary() {
                return Err(CoreError::PrimaryAccount);
            }
            let account = directory.running.remove(at);
            drop(directory);
            account.end(Topics::Unsubscribe);
            account.home.dir().map(Path::to_owned)
        } else if let Some(at) = directory.failed.iter().position(|(a, _)| *a == address) {
            directory.failed.remove(at);
            Some(wiring.accounts_dir().join(address.to_string()))
        } else {
            return Err(CoreError::NoAccount);
        }
    };
    let erased = match dir {
        Some(dir) => {
            tracing::info!("removed an account");
            erase(&dir)
        }
        None => Ok(()),
    };
    crate::emit_accounts_changed();
    erased
}

// ── Backups ──────────────────────────────────────────────────────────────────

/// Writes the account at `address` to the new file `to`, encrypted under
/// `passphrase`.
pub(crate) fn save_backup(
    key: &StoreKey,
    address: &str,
    to: &Path,
    passphrase: &str,
) -> Result<(), CoreError> {
    let account = find_named(address)?;
    if account.home == Home::Memory {
        return Err(CoreError::TemporaryAccount);
    }
    // A connection of its own, so the account goes on while a long history is copied.
    let network = with_node(|n| n.private_network.clone());
    backup::write(&account.home.open_chat_db(key)?, &network, to, passphrase)?;
    tracing::info!("saved a backup of an account");
    Ok(())
}

/// Starts the account in the backup `from` as a new installation of it, in place of
/// the primary account when nobody has used that yet, and beside the others
/// otherwise. Returns its address.
pub(crate) fn restore_backup(
    wiring: &Wiring,
    from: &Path,
    passphrase: &str,
) -> Result<String, CoreError> {
    let unused = find(None)
        .ok()
        .filter(|primary| {
            primary.with_display(|d| d.state.chats.is_empty() && d.state.deleted.is_empty())
        })
        .map(|primary| primary.account.clone());
    let new_dir = |address: &AccountAddr| match &unused {
        Some(_) => wiring.instance_dir.clone(),
        None => wiring.accounts_dir().join(address.to_string()),
    };
    let network = with_node(|n| n.private_network.clone());
    let account = with_staging(wiring, |staging| {
        let chat_db = staging.join(CHAT_DB);
        let address = backup::read(from, &network, passphrase, &chat_db, &wiring.key)?;
        if list().iter().any(|a| a.address == address.to_string()) {
            return Err(CoreError::AccountExists);
        }
        if let Some(primary) = &unused {
            return replace(wiring, primary, staging);
        }
        let dir = new_dir(&address);
        let started = move_databases(staging, &dir)
            .map_err(|e| InitError::Internal(format!("writing {} failed: {e}", dir.display())))
            .and_then(|()| start_kept(wiring, &address, dir.clone()));
        if started.is_err() {
            if let Err(e) = erase(&dir) {
                tracing::error!("{e}");
            }
        }
        let account = started?;
        add(account.clone());
        Ok(account)
    })?;
    tracing::info!("restored an account from a backup");
    crate::emit_accounts_changed();
    Ok(account.address.to_string())
}

/// Has the account at `address`, which another computer removed this one from, run
/// here again as a new installation.
pub(crate) fn rejoin(wiring: &Wiring, address: &str) -> Result<(), CoreError> {
    let account = find_named(address)?.account.clone();
    if !account.with_display(|d| d.devices.is_removed()) {
        return Err(CoreError::DeviceNotRemoved);
    }
    if account.home == Home::Memory {
        return Err(CoreError::TemporaryAccount);
    }
    with_staging(wiring, |staging| {
        let chat_db = staging.join(CHAT_DB);
        backup::create_private(&chat_db)
            .map_err(|e| CoreError::Internal(format!("writing {CHAT_DB} failed: {e}")))?;
        let old = account.home.open_chat_db(&wiring.key)?;
        persistence::copy_for_new_installation(&old, &chat_db, wiring.key.as_str())?;
        drop(old);
        replace(wiring, &account, staging)
    })?;
    tracing::info!("an account is back after it was removed here");
    crate::emit_accounts_changed();
    Ok(())
}

/// Runs `f` with an empty directory for databases that are still being made.
fn with_staging<T>(
    wiring: &Wiring,
    f: impl FnOnce(&Path) -> Result<T, CoreError>,
) -> Result<T, CoreError> {
    let staging = wiring.instance_dir.join(".restoring");
    let clear = || match fs::remove_dir_all(&staging) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    };
    clear()
        .and_then(|()| fs::create_dir_all(&staging))
        .map_err(|e| CoreError::Internal(format!("cannot use {}: {e}", staging.display())))?;
    let done = f(&staging);
    if let Err(e) = clear() {
        tracing::error!("clearing up after a backup failed: {e}");
    }
    done
}

/// Ends the account `old` and starts the one in `staging` in its directory. Goes back
/// to the old one when that fails.
fn replace(
    wiring: &Wiring,
    old: &Arc<ChatAccount>,
    staging: &Path,
) -> Result<Arc<ChatAccount>, CoreError> {
    let dir = old.home.dir().ok_or(CoreError::TemporaryAccount)?;
    let replaced = dir.join(REPLACED);
    let at = {
        let mut directory = directory_mut();
        let at = directory.running.iter().position(|a| Arc::ptr_eq(a, old));
        let at = at.ok_or(CoreError::NoAccount)?;
        directory.running.remove(at);
        at
    };
    let known = old.with_display(|d| d.devices.clone());
    old.end(Topics::Unsubscribe);
    let open = || {
        start(
            wiring,
            old.home.clone(),
            old.home.open_chat_db(&wiring.key)?,
        )
    };
    let started = move_databases(dir, &replaced)
        .and_then(|()| move_databases(staging, dir))
        .map_err(|e| InitError::Internal(format!("replacing the account failed: {e}")))
        .and_then(|()| open());
    let (running, outcome) = match started {
        Ok(account) => {
            if let Err(e) = fs::remove_dir_all(&replaced) {
                tracing::error!("erasing the account this one replaced failed: {e}");
            }
            (account.clone(), Ok(account))
        }
        Err(e) => {
            move_databases(dir, staging)
                .map_err(|e| CoreError::Internal(format!("clearing the new account: {e}")))?;
            finish_replacing(dir)?;
            let account = open()?;
            // What the log said before still holds where it can't be read now.
            account.with_display_mut(|d| d.devices.keep_newer(known));
            (account, Err(e.into()))
        }
    };
    directory_mut().running.insert(at, running);
    outcome
}

/// What a directory being erased is renamed to, so that one cut short is
/// finished by [`restore`] rather than read as an account.
const ERASING: &str = ".erasing-";

/// Erases an account's directory. One that is not there is erased already.
fn erase(dir: &Path) -> Result<(), CoreError> {
    let name = dir.file_name().unwrap_or_default().to_string_lossy();
    let erasing = dir.with_file_name(format!("{ERASING}{name}"));
    let erased = match fs::rename(dir, &erasing) {
        Ok(()) => fs::remove_dir_all(&erasing),
        Err(e) => Err(e),
    };
    match erased {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(CoreError::Internal(format!(
            "erasing the account's files in {} failed: {e}",
            dir.display()
        ))),
        _ => Ok(()),
    }
}

/// Starts each account kept on disk that is not running, all at once, since each
/// asks the contact registry several times. One that fails is listed with why
/// and does not stop the others.
pub(crate) fn restore(wiring: &Wiring) {
    let kept = kept_accounts(&wiring.accounts_dir());
    let stopped: Vec<(AccountAddr, PathBuf)> = {
        let directory = directory();
        kept.into_iter()
            .filter(|(address, _)| directory.running.iter().all(|a| a.address != *address))
            .collect()
    };
    if stopped.is_empty() {
        return;
    }
    let started = thread::scope(|scope| {
        let starting: Vec<_> = stopped
            .into_iter()
            .map(|(address, dir)| {
                let expected = address.clone();
                let start = scope.spawn(move || start_kept(wiring, &expected, dir));
                (address, start)
            })
            .collect();
        starting
            .into_iter()
            .map(|(address, start)| {
                let started = start.join().unwrap_or_else(|_| {
                    Err(InitError::Internal("starting the account panicked".into()))
                });
                (address, started)
            })
            .collect::<Vec<_>>()
    });
    for (address, started) in started {
        match started {
            Ok(account) => add(account),
            Err(e) => {
                tracing::error!("account {address} did not start: {e}");
                let mut directory = directory_mut();
                directory.failed.retain(|(addr, _)| *addr != address);
                directory.failed.push((address, e.to_string()));
            }
        }
    }
    crate::emit_accounts_changed();
}

fn start_kept(
    wiring: &Wiring,
    address: &AccountAddr,
    dir: PathBuf,
) -> Result<Arc<ChatAccount>, InitError> {
    make_ready(&dir, &wiring.key)?;
    let home = Home::Kept(dir);
    let chat_db = home.open_chat_db(&wiring.key)?;
    // Starting without its key would make another account under this name.
    let seed = persistence::account_seed(&chat_db)
        .map_err(|e| InitError::Internal(format!("read account from chat.db failed: {e}")))?;
    let kept = seed.map(|s| AccountAddr::from(&Ed25519SigningKey::from_seed(&s).verifying_key()));
    if kept.as_ref() != Some(address) {
        return Err(InitError::Internal("its key is missing".into()));
    }
    start(wiring, home, chat_db)
}

/// The accounts with a directory in `accounts_dir`, oldest first. Finishes
/// erasing one that was cut short.
fn kept_accounts(accounts_dir: &Path) -> Vec<(AccountAddr, PathBuf)> {
    let Ok(entries) = fs::read_dir(accounts_dir) else {
        return Vec::new();
    };
    let mut kept = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with(ERASING) {
            if let Err(e) = fs::remove_dir_all(entry.path()) {
                tracing::error!("erasing a removed account failed: {e}");
            }
        } else if let Ok(address) = name.parse::<AccountAddr>() {
            let made = entry.metadata().and_then(|m| m.created()).ok();
            kept.push((made, address, entry.path()));
        }
    }
    kept.sort_by_key(|(made, address, _)| (*made, address.to_string()));
    kept.into_iter()
        .map(|(_, address, dir)| (address, dir))
        .collect()
}

/// Ends every account. A temporary one is gone with it; a kept one comes back at
/// the next init, so its topics stay subscribed on the node, which goes on
/// running.
pub(crate) fn end_all() {
    let ended = std::mem::take(&mut *directory_mut());
    for account in ended.running {
        account.end(match account.home {
            Home::Memory => Topics::Unsubscribe,
            _ => Topics::Leave,
        });
    }
}

#[cfg(test)]
mod tests;
