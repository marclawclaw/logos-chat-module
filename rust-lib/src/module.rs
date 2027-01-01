//! Singleton module state plus pure helpers.
//!
//! The module runs several accounts over one delivery node. What they share is
//! here: [`ModuleState`], the workers on the node and what starting another
//! account takes, and [`NodeState`], what the node is doing. What each account
//! has of its own, its client and its conversations, is in `accounts`, behind
//! locks of its own.
//!
//! The locks, in the order a thread may take them:
//! 1. the module lock ([`module`]), for the lifecycle: init, shutdown, and
//!    starting or removing an account, network calls included;
//! 2. an account's client lock, held across libchat work;
//! 3. that account's display lock, which the read methods take alone;
//! 4. the node lock ([`with_node`]) or the routes' (`routes`), each held for a
//!    lookup or an update.
//!
//! A mutation locks the client (for the libchat call) then the display (to
//! record the result), never the reverse, so the two can't deadlock. No thread
//! holds the locks of two accounts, so one account's slow call never blocks
//! another's. Inbound decryption runs inside each client's own worker; its event
//! consumer takes only the display lock to record the result, so it never waits
//! on the client lock either.

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{SystemTime, UNIX_EPOCH};

use components::{CachedAuth, HttpAuthClient};
use logos_generic_chat::{ChatClient, ContactRegistry, SqliteStore};

use crate::accounts::Wiring;
use crate::delivery::{SdkDelivery, SdkPublisher};
use crate::names::Names;

/// The chat client as this module configures it: an installation of one
/// account, the delivery_module-backed [`SdkDelivery`]
/// transport, the devnet contact registry and account logs, and an in-memory
/// store. Its conversations last one session (see
/// [`LIBCHAT_PERSISTENCE_ENABLED`]).
pub(crate) type Client =
    ChatClient<SdkDelivery, ContactRegistry<SdkPublisher>, CachedAuth<HttpAuthClient>, SqliteStore>;

/// Whether libchat's state persists across restarts. Off: the installation and
/// MLS/crypto state are ephemeral. DirectV1 has no reload path in libchat yet
/// (a DirectV1 conversation's MLS state is never reloaded), so persisting would
/// strand crypto state a restart can't resume. The SQLCipher store
/// (`identity.db`) is kept behind this switch; flip it on once libchat can
/// reload DirectV1 state. The module's own state in `chat.db` persists
/// regardless, so a conversation from a previous session reads back as history
/// only.
pub(crate) const LIBCHAT_PERSISTENCE_ENABLED: bool = false;

// ── Delivery state ──────────────────────────────────────────────────────────

/// `Initialising` covers the gap between a successful init and delivery
/// reporting its node started (see `actions::start_delivery_bootstrap`), at
/// which point we report `Online` — distinct from `Stopped`, which means not
/// initialised. `Offline` is a started node that delivery reports
/// `Disconnected`, and it still takes calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeliveryStateKind {
    Initialising,
    Online,
    Offline,
    Error,
    Stopped,
}

impl DeliveryStateKind {
    /// Lowercase wire form — the `delivery_state` value carried by the
    /// `delivery_state_changed` event and the `Status` record.
    pub fn as_str(self) -> &'static str {
        match self {
            DeliveryStateKind::Initialising => "initialising",
            DeliveryStateKind::Online => "online",
            DeliveryStateKind::Offline => "offline",
            DeliveryStateKind::Error => "error",
            DeliveryStateKind::Stopped => "stopped",
        }
    }
}

/// Mirrors the payload of the `delivery_state_changed` event and the same
/// fields in `status`, except `starting` and `started`, which only this module
/// reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeliveryState {
    pub state: DeliveryStateKind,
    pub detail: String,
    /// This init dispatched `start` and waits for delivery's `nodeStarted`.
    pub starting: bool,
    /// This init's bootstrap started the node, so connectivity is this module's.
    pub started: bool,
    /// The node already existed and was not created by this process with its
    /// preset, so it keeps whatever settings it was created with.
    pub adopted: bool,
}

impl DeliveryState {
    pub fn initialising() -> Self {
        Self {
            state: DeliveryStateKind::Initialising,
            detail: String::new(),
            starting: false,
            started: false,
            adopted: false,
        }
    }

    pub fn stopped() -> Self {
        Self {
            state: DeliveryStateKind::Stopped,
            detail: String::new(),
            starting: false,
            started: false,
            adopted: false,
        }
    }
}

// ── ModuleState (module lock) ─────────────────────────────────────────────────

pub(crate) struct ModuleState {
    /// What starting another account takes.
    pub wiring: Wiring,
    /// Signal flag for the inbound bridge worker. The worker observes this between
    /// poll iterations so shutdown() bounds wait time at one poll period.
    pub inbound_stop: Arc<AtomicBool>,
    /// Inbound bridge worker handle (delivery_module events → clients, connection
    /// state, subscription forwarding). `Option` so `shutdown()` can `take()` it
    /// before `join`-ing while still under the module mutex.
    pub inbound_thread: Option<JoinHandle<()>>,
    /// Display-name worker handle. It exits once `NodeState::names` is reset,
    /// after at most the registry read in flight.
    pub names_thread: Option<JoinHandle<()>>,
}

/// Unreachable under `panic = "abort"` — the process dies before a
/// poisoning panic can return.
#[derive(Debug)]
pub(crate) struct LockPoisoned;

pub(crate) struct ModuleHandle {
    inner: Mutex<Option<ModuleState>>,
}

impl ModuleHandle {
    const fn new() -> Self {
        Self {
            inner: Mutex::new(None),
        }
    }

    pub(crate) fn with_state_mut<R>(
        &self,
        f: impl FnOnce(&mut ModuleState) -> R,
    ) -> Result<Option<R>, LockPoisoned> {
        let mut guard = self.inner.lock().map_err(|_| LockPoisoned)?;
        Ok(guard.as_mut().map(f))
    }

    /// Install a fresh state via `f`. No-op if one is already installed.
    pub(crate) fn install_with<E>(
        &self,
        f: impl FnOnce() -> Result<ModuleState, E>,
    ) -> Result<Result<InstallOutcome, E>, LockPoisoned> {
        let mut guard = self.inner.lock().map_err(|_| LockPoisoned)?;
        if guard.is_some() {
            return Ok(Ok(InstallOutcome::AlreadyInstalled));
        }
        match f() {
            Ok(state) => {
                *guard = Some(state);
                Ok(Ok(InstallOutcome::Installed))
            }
            Err(e) => Ok(Err(e)),
        }
    }

    pub(crate) fn take(&self) -> Result<Option<ModuleState>, LockPoisoned> {
        let mut guard = self.inner.lock().map_err(|_| LockPoisoned)?;
        Ok(guard.take())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum InstallOutcome {
    Installed,
    AlreadyInstalled,
}

static MODULE: OnceLock<ModuleHandle> = OnceLock::new();

pub(crate) fn module() -> &'static ModuleHandle {
    MODULE.get_or_init(ModuleHandle::new)
}

// ── NodeState (node lock) ─────────────────────────────────────────────────────

/// What every account shares and the read methods need, behind a lock held only
/// for a lookup or an update. Seeded by `actions::initialize`, reset on shutdown.
pub(crate) struct NodeState {
    pub delivery_state: DeliveryState,
    /// Names are public and read by address, so one cache serves every account.
    pub names: Names,
}

impl Default for NodeState {
    fn default() -> Self {
        Self {
            delivery_state: DeliveryState::stopped(),
            names: Names::default(),
        }
    }
}

static NODE: OnceLock<Mutex<NodeState>> = OnceLock::new();

fn node() -> &'static Mutex<NodeState> {
    NODE.get_or_init(|| Mutex::new(NodeState::default()))
}

/// Read the node state. `panic = "abort"` makes lock poisoning unreachable;
/// the `into_inner` recovery is a belt-and-braces no-op rather than a panic.
pub(crate) fn with_node<R>(f: impl FnOnce(&NodeState) -> R) -> R {
    let guard = node().lock().unwrap_or_else(|e| e.into_inner());
    f(&guard)
}

/// Mutate the node state. See [`with_node`] on poisoning.
pub(crate) fn with_node_mut<R>(f: impl FnOnce(&mut NodeState) -> R) -> R {
    let mut guard = node().lock().unwrap_or_else(|e| e.into_inner());
    f(&mut guard)
}

// ── Pure helpers ──────────────────────────────────────────────────────────────

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Short label derived from a `chat_id` — its first 8 characters, used as a
/// fallback when no nickname is set and as the `peer_label` on
/// `ConversationCreated` events. Slices on a char boundary so a future
/// non-ASCII id can't panic (which, under `panic = "abort"`, would abort the
/// host process).
pub(crate) fn short_label(chat_id: &str) -> &str {
    let end = chat_id
        .char_indices()
        .nth(8)
        .map_or(chat_id.len(), |(i, _)| i);
    &chat_id[..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    // Pins the lowercase wire format consumers parse against.
    #[test]
    fn delivery_state_kind_is_lowercase_on_the_wire() {
        assert_eq!(DeliveryStateKind::Initialising.as_str(), "initialising");
        assert_eq!(DeliveryStateKind::Online.as_str(), "online");
        assert_eq!(DeliveryStateKind::Offline.as_str(), "offline");
        assert_eq!(DeliveryStateKind::Error.as_str(), "error");
        assert_eq!(DeliveryStateKind::Stopped.as_str(), "stopped");
    }
}
