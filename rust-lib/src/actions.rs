//! Business operations. Each is a single semantic operation on one account that
//! owns its locking: operations that call into libchat take the account's client
//! lock ([`ChatAccount::with_client`]) for the call; the read methods and the
//! recording of results take its display lock ([`ChatAccount::with_display`]). A
//! mutation takes the client lock then the display lock — never the reverse — so
//! the two can't deadlock. `lib.rs` invokes these from the `ChatModule` trait
//! implementation.

use std::collections::{BTreeSet, HashSet};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::Duration;

use account_log::{AccountLog, Context, Ed25519SigningKey};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use components::{CachedAuth, HttpAuthClient};
use crossbeam_channel::{Receiver, Sender};
use libchat::ChatError;
use logos_account::{
    Account, AccountError, AccountProvider, AccountPublisher, AccountResolver, ChatRead, ChatWrite,
    Ed25519VerifyingKey, ProfileRead, ProfileWrite,
};
use logos_generic_chat::{
    ChatClientBuilder, ClientError, ContactRegistry, ConvoStatus, DebugData, Event, GroupMetadata,
    IdentityProvider, IdentityStore, Installation, PendingInstallation, RegistryPublishMode,
    SqliteStore, StorageConfig,
};
use message_store::Direction;

use crate::accounts::{
    self, AccountState, BridgeEnds, ChatAccount, ConvoHandle, Display, Home, Wiring,
};
use crate::anonymity::{self, Anonymity};
use crate::catch_up::Feed;
use crate::content::{self, Body, Text, Typed};
use crate::delivery::{delivery_outcome, DeliveryModuleNode};
use crate::devices::{self, Devices};
use crate::display_name::DisplayNameError;
use crate::group::{self, Details, Membership};
use crate::mix_parts;
use crate::reaction::{self, Reaction};
use crate::reports::inviting;
use crate::revision::{self, Revision};
use crate::status;
use crate::store_key::{KeyIn, StoreKey, SystemKeyring};
use crate::timer;
use crate::{Conversation, GroupMember, Message, Status, TypedContent, TypedMessage};

/// The devnet registry: DirectV1 publishes this installation's key package there
/// and fetches a peer's, and every account's log lives there too. Used unless
/// [`REGISTRY_URL_ENV`] names another one.
const DEFAULT_REGISTRY_URL: &str = "https://devnet.chat-kc.logos.co";

/// Environment variable overriding [`DEFAULT_REGISTRY_URL`], read at `init`.
const REGISTRY_URL_ENV: &str = "LOGOS_CHAT_CONTACT_REGISTRY_URL";

/// libchat's database, beside `chat.db`.
pub(crate) const IDENTITY_DB: &str = "identity.db";

/// The entry of an account's log that says its installation reads DirectV2
/// conversations. Logos' released chat app doesn't, and its account logs don't
/// say; it ignores the entry, as it does every one it doesn't know.
const DIRECT_V2: Context = Context::literal("phi-chat.direct-v2");

/// Whether the account with `log` can be invited to a DirectV2 conversation.
fn reads_direct_v2(log: &AccountLog) -> bool {
    log.text_for(&DIRECT_V2).contains(&"1")
}

/// The name libchat gives the group that a DirectV2 conversation is to the one
/// it invites.
const DIRECT_GROUP_NAME: &str = "DM";

/// Environment variable naming a JSON file whose object is passed to
/// delivery_module's `createNode` as is, in place of the config built from
/// `delivery_preset`. Read at `init`.
const DELIVERY_CONFIG_PATH_ENV: &str = "LOGOS_CHAT_DELIVERY_CONFIG_PATH";

/// How long a held account log confirms a peer's signer before re-fetching,
/// and so how long a revoked signer can still pass.
/// A new installation of a contact is noticed when its account's log is read anew, so
/// this is also how long that takes.
const AUTH_CACHE_TTL: Duration = Duration::from_secs(10 * 60);

use crate::module::{
    now_ms, short_label, with_node, with_node_mut, Client, DeliveryState, DeliveryStateKind,
    ModuleState, NodeState,
};
use crate::names::Names;
use crate::network::Network;
use crate::persistence::{
    self, display_message, AppState, ChatSession, ConversationKind, Disappears, Kind,
    LastInstallation, MessageStates, Revised, SendState, Waiting,
};
use crate::privacy::Scope;

/// Failure modes for the steady-state methods (post-`initialize`).
#[derive(Debug, thiserror::Error)]
pub(crate) enum CoreError {
    #[error("module not initialised")]
    NotInit,
    #[error("no such account")]
    NoAccount,
    #[error("the primary account cannot be removed")]
    PrimaryAccount,
    #[error("the account runs here already")]
    AccountExists,
    #[error("a temporary account cannot be backed up")]
    TemporaryAccount,
    #[error("the account has no such installation")]
    NoDevice,
    #[error("this computer was removed from the account on another one")]
    DeviceRemoved,
    #[error("this computer is not removed from the account")]
    DeviceNotRemoved,
    #[error("the account did not start: {0}")]
    Start(#[from] InitError),
    #[error("conversation not found")]
    NotFound,
    #[error("{0}")]
    Internal(String),
    #[error(transparent)]
    Client(ClientError),
    #[error("conversation is from a previous session and kept for its history only")]
    HistoryOnly,
    #[error("chat.db: {0}")]
    Store(#[from] rusqlite::Error),
    #[error(transparent)]
    DisplayName(#[from] DisplayNameError),
    #[error("bad typed message: {0}")]
    BadContent(String),
    #[error("publishing the account's log failed: {0}")]
    Account(#[from] AccountError),
    #[error("{0}")]
    NotSent(String),
    #[error("no such message in the conversation")]
    NoMessage,
    #[error("the message cannot be sent again: {0}")]
    CannotResend(String),
    #[error("the message cannot be changed: {0}")]
    CannotRevise(String),
    #[error("this is not a group")]
    NotAGroup,
    #[error("you can't remove yourself from a group; leave it instead")]
    RemovesSelf,
    #[error("you left this group")]
    Left,
    #[error("you were removed from this group")]
    Removed,
    #[error("you are no longer in this group")]
    Out,
    #[error("this group needs to be repaired first")]
    NeedsRepair,
    #[error("another change to this group is under way; try again in about two minutes")]
    Busy,
    #[error("{0}")]
    BadArgument(String),
}

/// What openmls and libchat say, in text only, while a commit of ours waits to be
/// final.
const COMMIT_WAITS: [&str; 2] = ["a pending commit exists", "a commit is pending"];

impl From<ClientError> for CoreError {
    fn from(e: ClientError) -> Self {
        match e {
            ClientError::Chat(ChatError::NotAllowedInState { state, .. }) => match state {
                "Closed" => CoreError::Out,
                _ => CoreError::NeedsRepair,
            },
            ClientError::Chat(ChatError::Generic(e))
                if COMMIT_WAITS.iter().any(|w| e.contains(w)) =>
            {
                CoreError::Busy
            }
            ClientError::Chat(ChatError::Generic(e)) => CoreError::Internal(e),
            e => CoreError::Client(e),
        }
    }
}

/// Failure modes for [`initialize`].
#[derive(Debug, Clone, thiserror::Error)]
pub(crate) enum InitError {
    #[error("host did not assign an instance persistence path; start the host with a session or config dir")]
    NoPersistencePath,
    #[error("{0}")]
    Internal(String),
    #[error("{0}")]
    Delivery(String),
}

/// Character cap for a conversation-list preview. Mirrored on the UI so live and
/// rehydrated previews agree.
const PREVIEW_MAX_CHARS: usize = 160;

/// How many typed messages one read returns at most.
const TYPED_PAGE: usize = 200;

/// The bytes of typed messages after which a read takes no further one.
const TYPED_PAGE_BYTES: usize = 1_000_000;

// ── Lifecycle ────────────────────────────────────────────────────────────────

/// Start the primary account and the workers every account shares. The caller
/// then restores the other accounts, once the state this returns is installed.
/// `network` and `anonymity` are what the caller asked for, taken before a
/// client is built and can publish.
pub(crate) fn initialize(
    network: &Network,
    anonymity: Option<Anonymity>,
) -> Result<ModuleState, InitError> {
    anonymity::ask(anonymity, network);
    // A host that never set a persistence base path still stamps a context, with
    // the path left empty, so emptiness is the "host not configured" signal.
    let persistence_path = crate::context()
        .map(|ctx| ctx.instance_persistence_path)
        .filter(|path| !path.is_empty())
        .map(|path| network.dir(Path::new(&path)))
        .ok_or(InitError::NoPersistencePath)?;
    fs::create_dir_all(&persistence_path).map_err(|e| {
        InitError::Internal(format!("cannot create instance persistence path: {e}"))
    })?;

    let registry_url = registry_url(network, env_override(REGISTRY_URL_ENV));
    match network.private() {
        Some(_) => tracing::info!("contact registry: that of the private network"),
        None => tracing::info!("contact registry: {registry_url}"),
    }
    let node = Arc::new(DeliveryModuleNode::connect());
    let key = StoreKey::open(&persistence_path, &SystemKeyring).map_err(InitError::Internal)?;
    let key_in = key.key_in;
    let (wiring, ends) = Wiring::new(persistence_path, key, registry_url, node);

    // Do the fallible *local* setup (store open, client build) before touching
    // delivery_module. The node's lifecycle is irreversible — createNode rejects
    // duplicates and start is not idempotent (see the TODO in
    // `start_delivery_bootstrap`) — so a build failure must abort init before any
    // node exists; otherwise a partial init would strand a started, unowned node
    // with no workers and no way to stop it. Building the client subscribes the
    // core's inbound addresses, which queue on `subscribe_rx` until the node starts.
    accounts::make_ready(&wiring.instance_dir, &wiring.key)?;
    let home = Home::Primary(wiring.instance_dir.clone());
    let chat_db = home.open_chat_db(&wiring.key)?;
    // Before the client is built: its worker publishes at once, and what it
    // publishes waits while the node is starting.
    with_node_mut(|n| n.delivery_state = DeliveryState::initialising());
    let stop = Arc::new(AtomicBool::new(false));
    let started = accounts::start(&wiring, home, chat_db).and_then(|primary| {
        let bridge = start_bridge(&wiring, ends, stop.clone())
            .inspect_err(|_| accounts::abandon(&primary))?;
        Ok((primary, bridge))
    });
    let (primary, inbound_thread) =
        started.inspect_err(|_| with_node_mut(|n| n.delivery_state = DeliveryState::stopped()))?;
    let (name_reads, names_thread) = crate::names::spawn(HttpAuthClient::new(&wiring.registry_url));
    with_node_mut(|n| {
        n.private_network = network.id().to_owned();
        n.key_in = Some(key_in);
        n.names = Names::new(name_reads);
    });
    accounts::add(primary);

    Ok(ModuleState {
        wiring,
        inbound_stop: stop,
        inbound_thread: Some(inbound_thread),
        names_thread: Some(names_thread),
    })
}

/// Build the client of the account at `home` and read back its conversations.
/// Returns the account with its client's events, which its event consumer takes
/// together with the other end of `feeds`.
pub(crate) fn open_account(
    wiring: &Wiring,
    home: Home,
    mut chat_db: rusqlite::Connection,
    feeds: Sender<Feed>,
) -> Result<(ChatAccount, Receiver<Event>), InitError> {
    // libchat's state: the installation's key, its key packages and what it holds
    // of each conversation. A temporary account has no directory, so its store is
    // in memory.
    let mut storage = match home.dir() {
        Some(dir) => SqliteStore::new(StorageConfig::Encrypted {
            path: dir.join(IDENTITY_DB).display().to_string(),
            key: wiring.key.as_str().to_owned(),
        })
        .map_err(|e| InitError::Internal(format!("open {IDENTITY_DB} failed: {e}")))?,
        None => SqliteStore::in_memory(),
    };

    // A peer given only the account address reads the account's log, which
    // endorses this installation, and opens a conversation with it. The same
    // server checks every other participant against their account's log.
    //
    // Each account has HTTP clients of its own, so no connection to the registry
    // carries the requests of two.
    let auth = HttpAuthClient::new(&wiring.registry_url);
    let start = start_installation(&chat_db, &mut storage, auth.clone())?;
    let (transport, publisher) = wiring.transport(home.scope(), feeds);
    // Submit over the registry's HTTP API, which acknowledges each bundle. The
    // delivery wire it offers instead is fire-and-forget, so a rejected bundle
    // would surface only as a peer failing to resolve us much later.
    let registry = ContactRegistry::new(
        transport.publisher(),
        &wiring.registry_url,
        RegistryPublishMode::Http,
    );
    let built = ChatClientBuilder::new(start.installation)
        .transport(transport)
        .registration(registry)
        .auth(CachedAuth::new(auth.clone(), AUTH_CACHE_TTL))
        .storage(storage)
        .build()
        .map_err(|e| InitError::Internal(format!("client build failed: {e}")));
    // A client that failed to build may have subscribed already.
    let (client, events) = built.inspect_err(|_| publisher.leave())?;

    persistence::fail_interrupted_sends(&chat_db)
        .map_err(|e| InitError::Internal(format!("write chat.db failed: {e}")))
        .inspect_err(|_| publisher.leave())?;
    persistence::erase_due(&mut chat_db, now_ms())
        .map_err(|e| InitError::Internal(format!("write chat.db failed: {e}")))
        .inspect_err(|_| publisher.leave())?;
    let state = read_back(&chat_db, &client).inspect_err(|_| publisher.leave())?;

    // What was published since the account last listened is older than what
    // arrives from here on, and is read first.
    let listened = persistence::listened_until(&chat_db)
        .map_err(|e| InitError::Internal(format!("read chat.db failed: {e}")))
        .inspect_err(|_| publisher.leave())?;
    if listened.is_some() {
        publisher.inbox.hold();
    }

    let address = start.account.addr();
    let account = ChatAccount::new(
        address,
        home,
        Some(AccountState {
            client,
            account: start.account,
            registry: auth.clone(),
            event_thread: None,
            catch_up_thread: None,
            publisher,
        }),
        Display {
            state,
            chat_db: Some(chat_db),
            own_name: start.name,
            devices: start.devices,
        },
    );
    Ok((account, events))
}

/// The conversations `chat_db` keeps, and those only `client` holds, from a
/// launch that ended between the two. One that `client` can't go on with is
/// history-only: it is from before libchat's state was kept, or its state does
/// not load.
fn read_back(chat_db: &rusqlite::Connection, client: &Client) -> Result<AppState, InitError> {
    let unwritten = |e| InitError::Internal(format!("write chat.db failed: {e}"));
    let mut state = persistence::load_state(chat_db)
        .map_err(|e| InitError::Internal(format!("read chat.db failed: {e}")))?;
    for session in state.chats.values_mut() {
        session.history_only = true;
    }
    let held = client
        .list_all_conversations()
        .map_err(|e| InitError::Internal(format!("list_all_conversations failed: {e}")))?;
    for convo_id in held {
        if state.deleted.contains(&convo_id) {
            continue;
        }
        let protocol = match client.convo_type(&convo_id) {
            Ok(protocol) => protocol.to_owned(),
            Err(e) => {
                tracing::error!("conversation {convo_id} did not load: {e}");
                continue;
            }
        };
        let details = Details::read(client, &convo_id);
        if let Some(session) = state.chats.get_mut(&convo_id) {
            session.history_only = false;
            session.protocol = Some(protocol);
            if session.kind == ConversationKind::Group && details.apply(session) {
                persistence::save_chat(chat_db, session).map_err(unwritten)?;
            }
            continue;
        }
        // Deleted after the account was out of it (`delete_conversation`).
        if details.is_out() {
            continue;
        }
        let session = missing_session(client, &convo_id, protocol, details);
        persistence::save_chat(chat_db, &session).map_err(unwritten)?;
        state.chats.insert(convo_id, session);
    }
    Ok(state)
}

/// The session of a conversation that `client` holds and `chat.db` lacks.
fn missing_session(
    client: &Client,
    convo_id: &str,
    protocol: String,
    details: Details,
) -> ChatSession {
    let meta = client.group_metadata(convo_id).ok();
    let meta = meta.filter(|_| protocol.starts_with("Group"));
    let members = client.members(convo_id).unwrap_or_default();
    let own = client.addr();
    let others: BTreeSet<String> = members
        .iter()
        .map(|member| member.account.to_string())
        .filter(|address| *address != own)
        .collect();
    // To the one it invites, a DirectV2 conversation is a group under this name.
    let is_direct = meta.as_ref().is_none_or(|m| m.name == DIRECT_GROUP_NAME) && others.len() == 1;
    if is_direct {
        return ChatSession {
            protocol: Some(protocol),
            peer: others.into_iter().next(),
            ..ChatSession::new(convo_id, ConversationKind::Direct)
        };
    }
    let mut group = ChatSession {
        protocol: Some(protocol),
        ..ChatSession::new(convo_id, ConversationKind::Group)
    };
    details.apply(&mut group);
    group
}

/// Listen to delivery_module and start the bridge on what it reports.
fn start_bridge(
    wiring: &Wiring,
    ends: BridgeEnds,
    stop: Arc<AtomicBool>,
) -> Result<JoinHandle<()>, InitError> {
    // Register listeners before the node starts — `connectionStateChanged` and
    // `nodeStarted` fire during start and are not re-emitted, so a late
    // subscribe misses them.
    // The subscriptions are handed to the bridge worker, which polls them; nothing
    // arrives until `start_delivery_bootstrap` starts the node.
    let mut dm = crate::modules().delivery_module;
    let messages_sub = dm
        .on_message_received()
        .map_err(|e| InitError::Delivery(format!("subscribe(messageReceived) failed: {e}")))?;
    let started_sub = dm
        .on_node_started()
        .map_err(|e| InitError::Delivery(format!("subscribe(nodeStarted) failed: {e}")))?;
    let sends = crate::inbound::SendEvents {
        accepted: ends.accepted_rx,
        propagated: dm.on_message_propagated().map_err(|e| {
            InitError::Delivery(format!("subscribe(messagePropagated) failed: {e}"))
        })?,
        failed: dm
            .on_message_error()
            .map_err(|e| InitError::Delivery(format!("subscribe(messageError) failed: {e}")))?,
    };
    let conn_sub = match dm.on_connection_state_changed() {
        Ok(sub) => Some(sub),
        Err(e) => {
            // Non-fatal: messaging still works; we just won't surface
            // delivery_state changes pushed by the node.
            tracing::error!("init: subscribe(connectionStateChanged) failed: {e}");
            None
        }
    };
    let receives = crate::inbound::ReceiveEvents {
        messages: messages_sub,
        fetched: ends.fetched_rx,
        routes: wiring.routes.clone(),
        live: wiring.live.clone(),
    };
    Ok(crate::inbound::spawn_bridge(
        stop,
        receives,
        started_sub,
        conn_sub,
        ends.subscribe_rx,
        ends.held,
        sends,
    ))
}

/// What a launch runs as.
struct Start<P> {
    /// The account kept in `chat.db`.
    account: Account<P>,
    /// A new installation, which the account's log endorses.
    installation: Installation,
    /// The name the account's log gives it, empty for none.
    name: String,
    devices: Devices,
}

/// Run as the account kept in `chat.db` and the installation kept in `store`,
/// making and keeping whichever is not there yet. The account's log is published
/// only when it doesn't endorse that installation, or doesn't say that it reads
/// DirectV2, as at the first launch.
///
/// The log endorses the account's installations on other computers too, which stay. An
/// installation that the log revoked is not endorsed again: somebody removed this
/// computer from the account, and has to bring it back (`accounts::rejoin`).
///
/// With an installation the log has already endorsed, a launch needs no registry.
fn start_installation<P>(
    chat_db: &rusqlite::Connection,
    store: &mut impl IdentityStore,
    provider: P,
) -> Result<Start<P>, InitError>
where
    P: AccountProvider + AccountPublisher + Clone,
{
    let failed =
        |what: &str, e: &dyn std::fmt::Display| InitError::Internal(format!("{what} failed: {e}"));
    let seed =
        persistence::account_seed(chat_db).map_err(|e| failed("read account from chat.db", &e))?;
    let signing_key = match seed {
        Some(seed) => Ed25519SigningKey::from_seed(&seed),
        None => {
            let signing_key = Ed25519SigningKey::generate();
            // Kept before anything is published under it, so no published
            // account is lost to a failed write.
            persistence::save_account_seed(chat_db, &signing_key.seed())
                .map_err(|e| failed("keep account in chat.db", &e))?;
            signing_key
        }
    };
    let mut account = Account::from_signing_key(signing_key, provider.clone());
    let addr = account.addr();

    let kept = Installation::load(store).map_err(|e| failed("read installation", &e))?;
    let is_new = kept.is_none();
    let installation =
        kept.unwrap_or_else(|| PendingInstallation::generate().complete(addr.clone()));
    if *installation.account() != addr {
        return Err(InitError::Internal(format!(
            "{IDENTITY_DB} belongs to another account than chat.db"
        )));
    }
    let key = Ed25519VerifyingKey::from_canonical_slice(installation.signer_key().as_bytes())
        .map_err(|e| failed("read installation key", &e))?;

    let mut resolver = AccountResolver::new(provider);
    let log = match resolver.resolve(&addr) {
        Ok(log) => log,
        Err(e) if is_new => return Err(failed("read account log", &e)),
        Err(e) => {
            tracing::warn!("reading the account's log failed, going on without: {e}");
            let name = persistence::account_name(chat_db)
                .map_err(|e| failed("read account from chat.db", &e))?;
            return Ok(Start {
                account,
                installation,
                name,
                devices: Devices::of(&key, None),
            });
        }
    };
    let name = log.and_then(|log| log.display_name()).unwrap_or_default();
    let name = name.to_owned();
    persistence::save_account_name(chat_db, &name)
        .map_err(|e| failed("write account to chat.db", &e))?;

    let mut devices = Devices::of(&key, log.map(|log| log.as_ref()));
    let endorsed = log.map_or_else(Vec::new, |log| log.chat_signers());
    let is_announced = log.is_some_and(|log| reads_direct_v2(log.as_ref()));
    if !devices.is_removed() && !(endorsed.contains(&key) && is_announced) {
        // The installation that ran here before this one, whose keys are gone. Nobody
        // can invite it, and it would stay in every conversation.
        let last = persistence::last_installation(chat_db)
            .map_err(|e| failed("read account from chat.db", &e))?;
        let is_gone = |signer: &Ed25519VerifyingKey| match last {
            _ if !is_new || *signer == key => false,
            LastInstallation::Known(last) => signer.to_bytes() == last,
            LastInstallation::None => false,
            // Each launch of an earlier version of this module revoked every other
            // installation, so this account ran nowhere else.
            LastInstallation::Unrecorded => true,
        };
        let gone = match log {
            Some(log) => devices::signer_entries(log.as_ref(), is_gone)
                .map_err(|e| failed("read account log", &e))?,
            None => Vec::new(),
        };
        let mut update = account.update();
        for index in gone {
            update = update.revoke(index);
        }
        if !endorsed.contains(&key) {
            update = update.endorse_chat_signer(&key);
        }
        if !is_announced {
            update = update.endorse_text(DIRECT_V2, "1");
        }
        let log = update
            .publish()
            .map_err(|e| failed("publish account", &e))?
            .verify(&addr)
            .map_err(|e| failed("publish account", &e))?;
        devices = Devices::of(&key, Some(&log));
    }
    if is_new {
        // Once its endorsement is out: a kept one is taken for endorsed.
        installation
            .save(store)
            .map_err(|e| failed("keep installation", &e))?;
    }
    persistence::save_installation(chat_db, &key.to_bytes())
        .map_err(|e| failed("write account to chat.db", &e))?;
    Ok(Start {
        installation,
        account,
        name,
        devices,
    })
}

/// A set, non-empty environment variable's value.
fn env_override(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

/// The contact registry to use: a private network's own, else `override_url`
/// when given, else the devnet one.
fn registry_url(network: &Network, override_url: Option<String>) -> String {
    match network.private() {
        Some(private) => private.directory().to_owned(),
        None => override_url.unwrap_or_else(|| DEFAULT_REGISTRY_URL.to_owned()),
    }
}

/// What `createNode` is called with.
#[derive(Debug)]
struct NodeConfig {
    json: String,
    /// Names where the config came from, for logs and for telling this module's
    /// own node from an adopted one.
    source: String,
    /// The anonymity level a node created from it runs at, where that is known.
    anonymity: Option<Anonymity>,
}

/// The `createNode` config.
///
/// A private network has its own. Else, with `config_path`, the file's contents must parse as a JSON object and are
/// used verbatim; otherwise the config is the layered shape for `preset`, with
/// the anonymity level `asked`, or the preset's own.
///
/// # Errors
/// When the file cannot be read, or does not hold a JSON object.
fn delivery_config(
    network: &Network,
    asked: Option<Anonymity>,
    config_path: Option<&str>,
) -> Result<NodeConfig, String> {
    let preset = match network {
        Network::Preset(preset) => preset,
        Network::Private(private) => {
            return Ok(NodeConfig {
                json: private.node_config().to_string(),
                source: format!("private network {}", network.id()),
                anonymity: Some(Anonymity::Off),
            });
        }
    };
    let Some(path) = config_path else {
        // The layered app-developer shape from delivery_module's docs. Only
        // wrapper keys may sit at the top level: any bare key (a top-level
        // logLevel included) reroutes the config to the legacy flat parser,
        // whose port defaults are fixed values — the layered path defaults
        // every unpinned listening port to 0 (OS-assigned), which is what keeps
        // instances sharing a host apart.
        let mut config = serde_json::json!({
            "mode": "Core",
            "preset": preset,
            "messagingOverrides": { "logLevel": "ERROR" },
        });
        // Stated even where it is the preset's own, so a delivery_module with
        // another default can't make `Status.anonymity` untrue.
        let anonymity = asked.or_else(|| Anonymity::preset_default(preset));
        if let Some(level) = anonymity {
            config["messagingOverrides"]["anonymityLevel"] = level.delivery_name().into();
        }
        return Ok(NodeConfig {
            json: config.to_string(),
            source: format!("preset {preset}"),
            anonymity,
        });
    };
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("{DELIVERY_CONFIG_PATH_ENV}: cannot read {path}: {e}"))?;
    let config: serde_json::Value = serde_json::from_str(&text)
        .map_err(|e| format!("{DELIVERY_CONFIG_PATH_ENV}: {path} is not valid JSON: {e}"))?;
    if !config.is_object() {
        return Err(format!(
            "{DELIVERY_CONFIG_PATH_ENV}: {path} must hold a JSON object"
        ));
    }
    Ok(NodeConfig {
        json: config.to_string(),
        source: format!("config file {path}"),
        anonymity: Anonymity::stated_in(&config),
    })
}

/// The node this process last created in delivery_module. This module never
/// stops the node, so an init after `shutdown` is refused by the node an
/// earlier init created: this module's own, not an adopted one.
struct OwnNode {
    /// The config source (see [`NodeConfig`]) it was created from.
    source: String,
    /// It is on a private network.
    private: bool,
    /// The anonymity level it was created with.
    anonymity: Option<Anonymity>,
    /// Its peer id, which tells it from one created later. `None` when
    /// delivery_module did not say.
    peer_id: Option<String>,
}

static OWN_NODE: Mutex<Option<OwnNode>> = Mutex::new(None);

fn own_node() -> MutexGuard<'static, Option<OwnNode>> {
    OWN_NODE.lock().unwrap_or_else(|e| e.into_inner())
}

/// Bootstrap delivery_module's node and report readiness, asynchronously.
///
/// Called by `lib.rs` *after* the module state is installed and the module lock
/// is released, so the async completion callbacks acquire a free lock and never
/// re-enter it. createNode → start are chained (start rejects until the node
/// exists), with a getNodeInfo between them that tells which node it is, and
/// every step runs off the dispatch (Qt event-loop) thread, so bootstrap, which
/// can take tens of seconds, never blocks it.
///
/// Readiness (`online`) is reported on delivery's `nodeStarted`, not on `start`'s
/// answer, which comes seconds before the node can send; the bridge worker
/// then forwards the core's queued inbound-address subscriptions to delivery_module
/// (see `inbound::forward_subscriptions`). We do NOT use delivery's earlier
/// `connectionStateChanged=Connected`, which fires mid-bootstrap ~tens of seconds
/// before the transport can service a call (gating the UI on it lets actions run
/// into the IPC timeout). The bridge worker keeps consuming connectionStateChanged
/// for reconnect/offline handling once we're started.
///
/// TODO: delivery_module's lifecycle should be owned by the host, not the
/// consumer. createNode rejects duplicates and start is not idempotent, so the
/// first consumer to bootstrap configures the node for every consumer after it;
/// this module then joins that node and reports it as adopted. Drop these calls
/// once the host bootstraps delivery_module and exposes it ready-to-use.
pub(crate) fn start_delivery_bootstrap(network: &Network, asked: Option<Anonymity>) {
    // An init that retries the bootstrap can ask for another level than the
    // init that installed the state.
    anonymity::ask(asked, network);
    let private = network.private().is_some();
    let config_path = env_override(DELIVERY_CONFIG_PATH_ENV);
    let NodeConfig {
        json,
        source,
        anonymity,
    } = match delivery_config(network, asked, config_path.as_deref()) {
        Ok(config) => config,
        Err(e) => {
            tracing::error!("init: {e}");
            set_delivery_error(e);
            return;
        }
    };
    tracing::info!("init: creating the delivery node from {source}");

    crate::modules()
        .delivery_module
        .create_node_async(&json, move |res| match delivery_outcome(res) {
            Ok(_) => with_peer_id(move |peer_id| {
                let peer_id = peer_id.ok();
                *own_node() = Some(OwnNode {
                    source,
                    private,
                    anonymity,
                    peer_id: peer_id.clone(),
                });
                start_node(anonymity, private, peer_id);
            }),
            Err(reason) => join_existing_node(source, private, reason),
        });
}

/// Calls `f` with the peer id of delivery_module's node, or why it told none.
fn with_peer_id(f: impl FnOnce(Result<String, String>) + Send + 'static) {
    crate::modules()
        .delivery_module
        .get_node_info_async("PeerId", move |res| {
            f(delivery_outcome(res).and_then(|id| match id {
                serde_json::Value::String(id) => Ok(id),
                other => Err(format!("PeerId is not text: {other}")),
            }))
        });
}

/// After a refused createNode: start the node that already exists, adopted
/// unless this process created it from `source`, or fail with createNode's
/// `reason` when there is none. delivery_module refuses a second createNode
/// before it reads the config, and answers getNodeInfo only while a node
/// exists, so an answer means the refusal was for that node.
///
/// Where a private network is involved, the node has to be the one created for
/// it: another would carry one network's messages to the other's nodes.
fn join_existing_node(source: String, private: bool, reason: String) {
    with_peer_id(move |peer_id| match peer_id {
        Ok(peer_id) => {
            // delivery_module does not tell a node's anonymity level, so it is
            // known of this module's own node only.
            let (own, on_private) = {
                let node = own_node();
                let node = node
                    .as_ref()
                    .filter(|node| node.peer_id.as_ref() == Some(&peer_id));
                (
                    node.filter(|node| node.source == source)
                        .map(|node| node.anonymity),
                    node.is_some_and(|node| node.private),
                )
            };
            let adopted = own.is_none();
            if adopted && (private || on_private) {
                set_delivery_error(
                    "delivery_module runs a node for another network already, and changes only \
                     once it restarts"
                        .into(),
                );
                return;
            }
            if adopted {
                let _scope = Scope::Kept.enter();
                tracing::warn!(
                    "delivery_module already has a node this module did not create \
                     from {source}; joining it with the settings it was created with"
                );
            }
            with_node_mut(|n| n.delivery_state.adopted = adopted);
            start_node(own.flatten(), private, Some(peer_id));
        }
        Err(_) => set_delivery_error(format!("delivery_module.createNode failed: {reason}")),
    });
}

/// Bootstrap step 2 of 2: start the node, which runs at the anonymity level
/// `anonymity` where that is known, is on the caller's private network if
/// `private`, and has `peer_id`. Its outcome arrives as `nodeStarted` (see
/// `record_node_started`). A node that may send openly against the caller's
/// setting is not joined at all.
fn start_node(anonymity: Option<Anonymity>, private: bool, peer_id: Option<String>) {
    if let Err(e) = anonymity::node_runs_at(anonymity, private, peer_id) {
        set_delivery_error(format!(
            "{e}: the level is fixed when delivery_module creates its node, and changes only \
             once delivery_module restarts"
        ));
        return;
    }
    // Before the dispatch: on a running node `nodeStarted` can arrive before
    // `start`'s own answer.
    with_node_mut(|n| n.delivery_state.starting = true);
    crate::modules().delivery_module.start_async(|res| {
        if let Err(e) = delivery_outcome(res) {
            with_node_mut(|n| {
                n.delivery_state.starting = false;
                set_delivery_state(
                    n,
                    DeliveryStateKind::Error,
                    &format!("delivery_module.start failed: {e}"),
                );
            });
        }
    });
}

/// Record an async-bootstrap failure in delivery_state, which is what logs it.
fn set_delivery_error(detail: String) {
    with_node_mut(|n| set_delivery_state(n, DeliveryStateKind::Error, &detail));
}

/// Whether to run the bootstrap again: true once for a bootstrap that failed
/// before the node started, which moves delivery_state back to initialising.
pub(crate) fn claim_delivery_retry() -> bool {
    with_node_mut(|n| {
        if n.delivery_state.state != DeliveryStateKind::Error || n.delivery_state.started {
            return false;
        }
        set_delivery_state(n, DeliveryStateKind::Initialising, "");
        true
    })
}

/// Consumes `ms`: ends every account and the shared workers, and resets the
/// node state, so a re-init starts clean. Called by `lib.rs` after taking the
/// singleton out of the module lock so a worker doesn't deadlock on its own next
/// acquire.
pub(crate) fn shutdown(mut ms: ModuleState) {
    ms.inbound_stop.store(true, Ordering::Relaxed);
    if let Some(handle) = ms.inbound_thread.take() {
        // Bounded by inbound::POLL_INTERVAL; ~50 ms worst case.
        let _ = handle.join();
    }
    accounts::end_all();
    with_node_mut(|n| *n = NodeState::default());
    anonymity::forget_node();
    if let Some(handle) = ms.names_thread.take() {
        let _ = handle.join();
    }
}

/// Write a chat's row to `chat.db`, so a failed write surfaces to the caller
/// instead of being reported as success and then vanishing on the next
/// restart.
pub(crate) fn persist_chat(d: &Display, chat_id: &str) -> Result<(), CoreError> {
    let chat_db = d.chat_db.as_ref().ok_or(CoreError::NotInit)?;
    let session = d.state.chats.get(chat_id).ok_or(CoreError::NotFound)?;
    persistence::save_chat(chat_db, session)?;
    Ok(())
}

/// `None` for an empty string, the empty-means-unset convention shared with
/// nicknames and a group's optional name/description.
pub(crate) fn non_empty(s: &str) -> Option<String> {
    if s.is_empty() {
        None
    } else {
        Some(s.to_string())
    }
}

/// A message of the conversation `convo_id`, recorded in the chat of the same
/// id: each conversation is its own chat until a rule bundles several.
pub(crate) fn chat_message(
    convo_id: &str,
    direction: Direction,
    timestamp_ms: u64,
    content: &[u8],
) -> message_store::Message {
    message_store::Message {
        chat_id: convo_id.to_owned(),
        convo_id: convo_id.to_owned(),
        direction,
        sender_account: None,
        sender_installation: None,
        message_id: None,
        timestamp_ms: timestamp_ms as i64,
        content: content.to_vec(),
    }
}

/// Record `message` in `chat.db`, with its chat's row when `chat_changed`, and
/// append it to the chat's list. The list takes it even when the write fails,
/// as the message was already sent or decrypted. Returns its `seq`, `None` for a chat
/// that is gone.
fn record_message(
    d: &mut Display,
    message: message_store::Message,
    chat_changed: bool,
) -> Result<Option<i64>, CoreError> {
    let Some(session) = d.state.chats.get_mut(&message.chat_id) else {
        return Ok(None);
    };
    let chat_db = d.chat_db.as_mut().ok_or(CoreError::NotInit)?;
    let recorded =
        persistence::record_message(chat_db, chat_changed.then_some(&*session), &message);
    let last = session.messages.last().map_or(0, |m| m.seq);
    let seq = *recorded.as_ref().unwrap_or(&last);
    session.messages.push(display_message(seq, message, false));
    Ok(Some(recorded?))
}

/// Record a typed message in `chat.db`, with its chat's row when
/// `chat_changed`. Returns its `seq`.
pub(crate) fn record_typed(
    d: &mut Display,
    message: &message_store::Message,
    chat_changed: bool,
) -> Result<i64, CoreError> {
    let session = d.state.chats.get(&message.chat_id);
    let chat_db = d.chat_db.as_mut().ok_or(CoreError::NotInit)?;
    let session = session.filter(|_| chat_changed);
    Ok(persistence::record_typed(chat_db, session, message)?)
}

/// Fails unless `convo_id` is a conversation of this session:
/// [`CoreError::NotFound`] for an unknown one, [`CoreError::HistoryOnly`] for
/// one kept from a previous session.
fn check_live(account: &ChatAccount, convo_id: &str) -> Result<(), CoreError> {
    match account.with_display(|d| d.state.chats.get(convo_id).map(|s| s.history_only)) {
        None => Err(CoreError::NotFound),
        Some(true) => Err(CoreError::HistoryOnly),
        Some(false) => Ok(()),
    }
}

/// [`check_live`], and fails too for a group the account left or was removed from.
pub(crate) fn check_open(account: &ChatAccount, convo_id: &str) -> Result<(), CoreError> {
    check_not_removed(account)?;
    check_live(account, convo_id)?;
    let membership = account.with_display(|d| d.state.chats.get(convo_id).map(|s| s.membership));
    membership.unwrap_or_default().check_open()
}

/// Fails on a computer that the account removed: nobody would read what it sends.
fn check_not_removed(account: &ChatAccount) -> Result<(), CoreError> {
    match account.with_display(|d| d.devices.is_removed()) {
        true => Err(CoreError::DeviceRemoved),
        false => Ok(()),
    }
}

/// The protocol `convo_id` runs. A client error is logged and reads as
/// unknown.
fn protocol(account: &ChatAccount, convo_id: &str) -> Option<String> {
    match account.with_client(|client| client.convo_type(convo_id)) {
        Ok(Ok(protocol)) => Some(protocol.to_owned()),
        Ok(Err(e)) => {
            tracing::warn!("reading the protocol of {convo_id} failed: {e}");
            None
        }
        Err(e) => {
            tracing::warn!("reading the protocol of {convo_id}: {e}");
            None
        }
    }
}

/// Fails while nothing can be sent without going against the caller's anonymity
/// setting. Asked before the client is, which logs a group's message as sent
/// even when its publish fails.
pub(crate) fn check_can_send() -> Result<(), CoreError> {
    anonymity::check().map_err(CoreError::NotSent)
}

/// Fails for a message of `len` bytes, too large to go through the mix network, when nothing may go
/// another way.
pub(crate) fn check_size(len: usize, mix_only: bool) -> Result<(), CoreError> {
    if mix_only && len > mix_parts::MAX_TEXT {
        return Err(CoreError::NotSent(format!(
            "the message is too large to send with anonymity required: it has {len} bytes, the \
             limit is {}",
            mix_parts::MAX_TEXT
        )));
    }
    Ok(())
}

// ── Identity ─────────────────────────────────────────────────────────────────

/// The primary account's address, which a peer needs to open a DirectV1
/// conversation with it (pass it to their `create_conversation`).
/// Takes no account's lock. The empty string before `init`.
pub(crate) fn get_address() -> String {
    accounts::find(None).map_or_else(|_| String::new(), |a| a.address.to_string())
}

/// The name the account at `address` presents itself under, as
/// `get_display_name` reports it.
pub(crate) fn display_name(address: &str) -> String {
    match accounts::find_named(address) {
        Ok(account) => account.with_display(|d| d.own_name.clone()),
        Err(_) => with_node_mut(|n| n.names.get(address)),
    }
}

/// Publish `name` as the account's own, and raise `display_name_changed` for
/// its address. The name it already has publishes nothing.
pub(crate) fn set_display_name(account: &ChatAccount, name: &str) -> Result<(), CoreError> {
    let name = crate::display_name::validate(name)?;
    // Under the client lock, so two renames publish one after the other and the
    // name held is the one published last.
    account.with_state(|state| {
        if account.with_display(|d| d.own_name == name) {
            return Ok(());
        }
        let signed = state.account.update().set_display_name(name).publish()?;
        let log = signed
            .verify(&account.address)
            .map_err(AccountError::from)?;
        // Raises it, and whatever another computer wrote before it.
        devices::heard(account, &log);
        tracing::info!("published a new display name");
        Ok(())
    })?
}

// ── Conversations ────────────────────────────────────────────────────────────

/// Open a direct conversation with `peer_address` (the account address from the
/// peer's `get_address`): a DirectV2 one, which reports delivery, where the peer's
/// account log says that it reads those, and a DirectV1 one otherwise. This sends
/// an MLS Welcome to the peer; the first message is sent separately via
/// `send_message`. Returns the conversation's handle.
pub(crate) fn create_conversation(
    account: &ChatAccount,
    peer_address: &str,
) -> Result<String, CoreError> {
    check_not_removed(account)?;
    check_can_send()?;
    let registry = account.with_state(|state| state.registry.clone())?;
    let is_v2 = match peer_address.parse() {
        Ok(peer) => match AccountResolver::new(registry).resolve(&peer) {
            Ok(log) => log.is_some_and(|log| reads_direct_v2(log.as_ref())),
            Err(e) => {
                tracing::warn!("reading the peer's account log failed: {e}");
                false
            }
        },
        // The client says what is wrong with it.
        Err(_) => false,
    };
    // libchat op under the client lock. Publish is async (see SdkDelivery), so
    // this returns without blocking on the network.
    let chat_id = account.with_client(|client| {
        inviting(|| match is_v2 {
            true => client.create_direct_conversation_v2(peer_address),
            false => client.create_direct_conversation(peer_address),
        })
    })??;

    tracing::info!("created direct conversation {chat_id}");
    let peer_label = short_label(&chat_id).to_owned();
    let protocol = protocol(account, &chat_id);
    account.with_display_mut(|d| {
        d.state.chats.insert(
            chat_id.clone(),
            ChatSession {
                protocol,
                peer: Some(peer_address.to_owned()),
                ..ChatSession::new(&chat_id, ConversationKind::Direct)
            },
        );
        persist_chat(d, &chat_id)
    })?;
    let handle = account.handle(&chat_id);
    crate::emit_conversation_created(
        &handle,
        true,
        &peer_label,
        ConversationKind::Direct.as_str(),
        "",
        "",
    );

    Ok(handle)
}

/// Create a GroupV3 conversation with this installation as its only member;
/// peers are invited afterwards via [`group::add_members`]. `name` and `desc` are
/// the group's shared metadata, carried to every joiner; both may be empty.
/// Returns the conversation's handle.
pub(crate) fn create_group_conversation(
    account: &ChatAccount,
    name: &str,
    desc: &str,
) -> Result<String, CoreError> {
    check_not_removed(account)?;
    let chat_id = account.with_client(|client| {
        client.create_group_conversation(&[], GroupMetadata::new(name, desc))
    })??;

    tracing::info!("created group conversation {chat_id}");

    let label = short_label(&chat_id).to_owned();
    let protocol = protocol(account, &chat_id);
    account.with_display_mut(|d| {
        d.state.chats.insert(
            chat_id.clone(),
            ChatSession {
                name: non_empty(name),
                description: non_empty(desc),
                protocol,
                ..ChatSession::new(&chat_id, ConversationKind::Group)
            },
        );
        persist_chat(d, &chat_id)
    })?;
    group::refresh(account, &chat_id);
    let handle = account.handle(&chat_id);
    crate::emit_conversation_created(
        &handle,
        true,
        &label,
        ConversationKind::Group.as_str(),
        name,
        desc,
    );

    Ok(handle)
}

/// The roster of the conversation `convo_id`, one [`GroupMember`] per account,
/// whichever of its installations are in: its committed members, then the invites
/// whose commit has not
/// landed; a direct conversation reports both participants. This is a plain
/// list with no error channel, mirroring `get_messages`: an unknown
/// conversation, or a client error, yields an empty array (the client error is
/// logged).
pub(crate) fn list_group_members(convo: &ConvoHandle) -> Vec<GroupMember> {
    let Ok(account) = accounts::find(convo.account.as_ref()) else {
        return Vec::new();
    };
    let convo_id = &convo.convo_id;
    if check_live(&account, convo_id).is_err() {
        return Vec::new();
    }
    let has_roles = account.with_display(|d| {
        let session = d.state.chats.get(convo_id);
        session.is_some_and(|s| s.kind == ConversationKind::Group)
    });
    let roster = account.with_client(|client| {
        let roles = client.group_roles(convo_id).ok().filter(|_| has_roles);
        let (members, invited) = (client.members(convo_id)?, client.pending_members(convo_id)?);
        Ok::<_, ClientError>((members, invited, roles))
    });
    match roster {
        Ok(Ok((committed, invited, roles))) => {
            let mut listed = HashSet::new();
            committed
                .into_iter()
                .map(|member| (member, false))
                .chain(invited.into_iter().map(|member| (member, true)))
                .filter(|(member, _)| listed.insert(member.account.to_string()))
                .map(|(member, pending)| GroupMember {
                    address: member.account.to_string(),
                    pending,
                    role: roles
                        .as_ref()
                        .map_or("", |roles| group::role_str(roles.role_of(&member.account)))
                        .to_owned(),
                })
                .collect()
        }
        Ok(Err(e)) => {
            tracing::warn!("list_group_members failed: {e}");
            Vec::new()
        }
        Err(e) => {
            tracing::warn!("list_group_members: {e}");
            Vec::new()
        }
    }
}

/// What `convo_id` reports about itself for debugging, each member entry
/// naming the account its signer acts for.
pub(crate) fn get_debug_data(convo: &ConvoHandle) -> Result<DebugData, CoreError> {
    let (account, convo_id) = (accounts::find(convo.account.as_ref())?, &convo.convo_id);
    check_live(&account, convo_id)?;
    let data = account.with_client(|client| {
        let mut data = client.debug_data(convo_id)?;
        if data.contains_key("members") {
            let accounts: Vec<(String, String)> = client
                .members(convo_id)?
                .into_iter()
                .map(|member| (member.signer_key.to_string(), member.account.to_string()))
                .collect();
            name_accounts(&mut data, &accounts);
        }
        Ok::<_, ClientError>(data)
    })??;
    Ok(data)
}

/// Add `account` to each entry of the debug data's `members` whose `signer`
/// `accounts` pairs with one.
fn name_accounts(data: &mut DebugData, accounts: &[(String, String)]) {
    let Some(serde_json::Value::Array(members)) = data.get_mut("members") else {
        return;
    };
    for member in members.iter_mut().filter_map(|m| m.as_object_mut()) {
        let signer = member.get("signer").and_then(|s| s.as_str());
        if let Some((_, account)) = accounts
            .iter()
            .find(|(key, _)| Some(key.as_str()) == signer)
        {
            member.insert("account".to_owned(), account.clone().into());
        }
    }
}

/// How the conversation `convo_id` is doing. Like `list_group_members` it has
/// no error channel: an unknown or history-only conversation, or a client error
/// (logged), reads as "unknown".
pub(crate) fn get_conversation_status(convo: &ConvoHandle) -> &'static str {
    let Ok(account) = accounts::find(convo.account.as_ref()) else {
        return "unknown";
    };
    let convo_id = &convo.convo_id;
    if check_live(&account, convo_id).is_err() {
        return "unknown";
    }
    match account.with_client(|client| client.conversation_status(convo_id)) {
        Ok(Ok(status)) => status::status_str(status),
        Ok(Err(e)) => {
            tracing::warn!("get_conversation_status failed: {e}");
            "unknown"
        }
        Err(e) => {
            tracing::warn!("get_conversation_status: {e}");
            "unknown"
        }
    }
}

/// Ask libchat to repair the conversation `convo_id`; what that takes, and
/// whether there is anything to do, is libchat's call.
pub(crate) fn repair_conversation(convo: &ConvoHandle) -> Result<(), CoreError> {
    let (account, convo_id) = (accounts::find(convo.account.as_ref())?, &convo.convo_id);
    check_open(&account, convo_id)?;
    account.with_client(|client| client.repair_conversation(convo_id))??;
    tracing::info!("repair_conversation {convo_id}");
    Ok(())
}

/// Every account's conversations.
pub(crate) fn list_conversations() -> Vec<Conversation> {
    accounts::running()
        .iter()
        .flat_map(|account| conversations(account))
        .collect()
}

fn conversations(account: &ChatAccount) -> Vec<Conversation> {
    account.with_display(|d| {
        d.state
            .chats
            .values()
            .map(|s| Conversation {
                convo_id: account.handle(&s.chat_id),
                account: account.address.to_string(),
                nickname: s.nickname.clone(),
                message_count: (s.older_messages + s.messages.len()) as i64,
                last_activity_ms: s.messages.last().map_or(0, |m| m.timestamp_ms as i64),
                kind: s.kind.as_str().to_string(),
                protocol: s.protocol.clone(),
                peer: s.peer.clone(),
                name: s.name.clone(),
                description: s.description.clone(),
                preview: s
                    .messages
                    .last()
                    .map(|m| m.content.chars().take(PREVIEW_MAX_CHARS).collect()),
                history_only: s.history_only,
                own_role: s.membership.role().to_owned(),
                invite_policy: s.membership.invite_policy().to_owned(),
                left: s.membership == Membership::Left,
                disappear_after_s: s.timer.map_or(0, |timer| timer.seconds.into()),
            })
            .collect()
    })
}

pub(crate) fn get_messages(convo: &ConvoHandle) -> Vec<Message> {
    let Ok(account) = accounts::find(convo.account.as_ref()) else {
        return Vec::new();
    };
    let convo_id = &convo.convo_id;
    account.with_display(|d| {
        let states = message_states(d, convo_id);
        d.state
            .chats
            .get(convo_id)
            .map(|s| s.messages.as_slice())
            .unwrap_or(&[])
            .iter()
            .map(|m| {
                let Extras {
                    sent,
                    reactions,
                    revised,
                    disappears,
                } = extras(
                    &account,
                    &states,
                    (Kind::Text, m.seq),
                    m.sender.as_deref(),
                    m.message_id.as_deref(),
                    m.from_self.then_some(m.delivered),
                );
                Message {
                    seq: m.seq,
                    from_self: m.from_self,
                    content: m.content.clone(),
                    timestamp_ms: m.timestamp_ms as i64,
                    sender: m.sender.clone(),
                    message_id: m.message_id.clone(),
                    delivered: sent.status == "delivered",
                    status: sent.status.to_owned(),
                    delivered_to: sent.delivered_to,
                    in_reply_to: m.in_reply_to.clone(),
                    reactions,
                    edited: revised == Some(Revised::Edited),
                    deleted: revised == Some(Revised::Deleted),
                    disappear_after_s: disappears.map_or(0, |d| d.seconds.into()),
                    disappears_at_ms: disappears.and_then(|d| d.at_ms),
                }
            })
            .collect()
    })
}

/// What is known of the messages of `convo_id`. A failed read is logged.
pub(crate) fn message_states(d: &Display, convo_id: &str) -> MessageStates {
    let read = d
        .chat_db
        .as_ref()
        .map(|db| persistence::message_states(db, convo_id));
    read.unwrap_or_else(|| Ok(MessageStates::default()))
        .inspect_err(|e| tracing::error!("reading what became of messages failed: {e}"))
        .unwrap_or_default()
}

/// What is known of a message beside its content.
struct Extras {
    /// Empty for a received one.
    sent: SendState,
    reactions: Vec<crate::Reaction>,
    revised: Option<Revised>,
    disappears: Option<Disappears>,
}

/// `delivered` is there for a message this installation sent.
fn extras(
    account: &ChatAccount,
    states: &MessageStates,
    (kind, seq): (Kind, i64),
    sender: Option<&str>,
    message_id: Option<&str>,
    delivered: Option<bool>,
) -> Extras {
    let own = account.address.to_string();
    let revised = states.revised(message_id, sender.unwrap_or(&own));
    Extras {
        sent: delivered.map_or_else(SendState::default, |delivered| {
            states.sent(message_id, delivered)
        }),
        reactions: match revised {
            Some(Revised::Deleted) => Vec::new(),
            _ => reactions_of(account, states, message_id),
        },
        revised,
        disappears: states.disappears(kind, seq),
    }
}

/// The reactions on a message.
fn reactions_of(
    account: &ChatAccount,
    states: &MessageStates,
    message_id: Option<&str>,
) -> Vec<crate::Reaction> {
    let own = account.address.to_string();
    states
        .reactions(message_id)
        .iter()
        .map(|(emoji, address)| crate::Reaction {
            emoji: emoji.clone(),
            address: address.clone(),
            from_self: *address == own,
        })
        .collect()
}

/// Encrypt and publish `body`. Returns the message's id. The caller holds
/// [`ChatAccount::lock_sends`] until it has recorded the message.
pub(crate) fn send(
    account: &ChatAccount,
    convo_id: &str,
    body: &[u8],
) -> Result<String, CoreError> {
    Ok(account.with_client(|client| client.send_message(convo_id, body))??)
}

/// Notes that the message `message_id` is being sent.
pub(crate) fn mark_sending(d: &Display, convo_id: &str, message_id: &str) -> Result<(), CoreError> {
    let chat_db = d.chat_db.as_ref().ok_or(CoreError::NotInit)?;
    Ok(persistence::mark_sending(chat_db, convo_id, message_id)?)
}

/// Sends the message `message_id` of this installation again: the same bytes, so
/// whoever has it already drops the copy. Of one that was edited or deleted it is
/// what told the others so.
pub(crate) fn resend_message(convo: &ConvoHandle, message_id: &str) -> Result<(), CoreError> {
    let (account, convo_id) = (accounts::find(convo.account.as_ref())?, &convo.convo_id);
    check_open(&account, convo_id)?;
    check_can_send()?;
    let _sending = account.lock_sends();
    for sent_as in account.with_display(|d| resendable(d, convo_id, message_id))? {
        account.with_client(|client| client.resend_message(convo_id, &sent_as))??;
        tracing::info!("sent a message again to {convo_id}");
        account.with_display(|d| mark_sending(d, convo_id, &sent_as))?;
    }
    crate::emit_message_status_changed(&account.handle(convo_id), message_id, "sending");
    Ok(())
}

/// The ids of what to send again for `message_id`. Fails unless it names one
/// message sent here that nobody is known to have and that is not on its way.
fn resendable(d: &Display, convo_id: &str, message_id: &str) -> Result<Vec<String>, CoreError> {
    let refuse = |why: &str| Err(CoreError::CannotResend(why.to_owned()));
    match sent_under(d, convo_id, message_id)? {
        0 => return refuse("no message sent here has this id"),
        1 => {}
        _ => return refuse("several messages with the same text share this id"),
    }
    let chat_db = d.chat_db.as_ref().ok_or(CoreError::NotInit)?;
    let states = persistence::message_states(chat_db, convo_id)?;
    let carriers = states.carriers(Some(message_id));
    if carriers.is_empty() {
        return match states.sent(Some(message_id), false).status {
            "sending" => refuse("it is still being sent"),
            _ => Ok(vec![message_id.to_owned()]),
        };
    }
    let waiting = carriers
        .iter()
        .filter(|(_, status)| !matches!(*status, "sending" | "delivered"));
    match waiting.map(|(id, _)| (*id).to_owned()).collect::<Vec<_>>() {
        ids if ids.is_empty() => refuse("it is still being sent, or has arrived"),
        ids => Ok(ids),
    }
}

/// How many messages this installation sent to `convo_id` under
/// `message_id`. libchat counts a DirectV1 conversation's messages anew in each
/// session, so a text sent first in two of them has one id.
pub(crate) fn sent_under(
    d: &Display,
    convo_id: &str,
    message_id: &str,
) -> Result<usize, CoreError> {
    let session = d.state.chats.get(convo_id).ok_or(CoreError::NotFound)?;
    let chat_db = d.chat_db.as_ref().ok_or(CoreError::NotInit)?;
    let texts = session
        .messages
        .iter()
        .filter(|m| m.from_self && m.message_id.as_deref() == Some(message_id));
    Ok(texts.count() + persistence::sent_typed(chat_db, convo_id, message_id)?)
}

pub(crate) fn send_message(convo: &ConvoHandle, content: &str) -> Result<(), CoreError> {
    send_text(convo, content, None).map(drop)
}

/// Send a text that answers the message `in_reply_to`. Returns its id.
pub(crate) fn send_reply(
    convo: &ConvoHandle,
    content: &str,
    in_reply_to: &str,
) -> Result<String, CoreError> {
    send_text(convo, content, Some(in_reply_to))
}

/// Send the text `content` and record it. Returns its id.
fn send_text(
    convo: &ConvoHandle,
    content: &str,
    in_reply_to: Option<&str>,
) -> Result<String, CoreError> {
    let (account, convo_id) = (accounts::find(convo.account.as_ref())?, &convo.convo_id);
    // The convo must exist before we encrypt+send. A concurrent delete between
    // this check and the record below is a benign race (the message goes out but
    // isn't kept for a convo the user just removed).
    check_open(&account, convo_id)?;
    check_can_send()?;
    let _sending = account.lock_sends();
    let timer = timer::current(&account, convo_id);
    let body = content::encode_text(content, in_reply_to, timer).map_err(CoreError::BadContent)?;
    check_size(body.len(), anonymity::mix_only())?;
    let message_id = send(&account, convo_id, &body)?;

    // Size, never the text: this file is handed to whoever is diagnosing a run,
    // and the one thing a chat log must not leak is what was said.
    tracing::info!("sent {} bytes to {convo_id}", content.len());

    let ts = now_ms();
    // Record before emitting: the message is already on the wire, but if the
    // local write fails we report failure rather than paint a "sent" bubble
    // the next restart would lose.
    let message = message_store::Message {
        message_id: Some(message_id.clone()),
        ..chat_message(convo_id, Direction::Sent, ts, &body)
    };
    account.with_display_mut(|d| {
        mark_sending(d, convo_id, &message_id)?;
        record_message(d, message, false)
    })?;
    crate::emit_message_sent(&account.handle(convo_id), content, ts as i64, &message_id);
    Ok(message_id)
}

/// Set or take back the account's reaction `emoji` on the message `message_id`.
pub(crate) fn set_reaction(
    convo: &ConvoHandle,
    message_id: &str,
    emoji: &str,
    on: bool,
) -> Result<(), CoreError> {
    let (account, convo_id) = (accounts::find(convo.account.as_ref())?, &convo.convo_id);
    reaction::validate(emoji).map_err(CoreError::BadContent)?;
    check_open(&account, convo_id)?;
    let own = account.address.to_string();
    let _sending = account.lock_sends();
    let is_on = account.with_display(|d| {
        if !is_listed(d, convo_id, message_id)? {
            return Err(CoreError::NoMessage);
        }
        let states = message_states(d, convo_id);
        if states.is_deleted(message_id) {
            return Err(CoreError::NoMessage);
        }
        let reactions = states.reactions(Some(message_id));
        Ok(reactions.iter().any(|(e, who)| e == emoji && *who == own))
    })?;
    if is_on == on {
        return Ok(());
    }
    check_can_send()?;
    let reaction = Reaction {
        message_id: message_id.to_owned(),
        payload: reaction::Payload {
            emoji: emoji.to_owned(),
            on,
            at: now_ms(),
        },
    };
    let body = reaction.encode().map_err(CoreError::BadContent)?;
    send(&account, convo_id, &body)?;
    tracing::info!("sent a reaction to {convo_id}");
    account.with_display(|d| record_reaction(&account, d, convo_id, &own, &reaction))?;
    Ok(())
}

/// Whether the conversation's messages, typed ones included, have `message_id`.
fn is_listed(d: &Display, convo_id: &str, message_id: &str) -> Result<bool, CoreError> {
    let session = d.state.chats.get(convo_id).ok_or(CoreError::NotFound)?;
    let mut ids = session
        .messages
        .iter()
        .filter_map(|m| m.message_id.as_deref());
    if ids.any(|id| id == message_id) {
        return Ok(true);
    }
    let chat_db = d.chat_db.as_ref().ok_or(CoreError::NotInit)?;
    Ok(persistence::has_typed(chat_db, convo_id, message_id)?)
}

/// Records the reaction of the account at `address`, and reports a change.
fn record_reaction(
    account: &ChatAccount,
    d: &Display,
    convo_id: &str,
    address: &str,
    reaction: &Reaction,
) -> Result<(), CoreError> {
    let chat_db = d.chat_db.as_ref().ok_or(CoreError::NotInit)?;
    if persistence::record_reaction(chat_db, convo_id, address, reaction)? {
        crate::emit_reactions_changed(&account.handle(convo_id), &reaction.message_id);
    }
    Ok(())
}

/// Send content that isn't text, and record it apart from the text. Returns its
/// message id.
pub(crate) fn send_typed_message(
    convo: &ConvoHandle,
    content: TypedContent,
) -> Result<String, CoreError> {
    let (account, convo_id) = (accounts::find(convo.account.as_ref())?, &convo.convo_id);
    let other_call = match content.content_type.as_str() {
        reaction::CONTENT_TYPE => Some("react with set_reaction"),
        revision::EDIT => Some("edit with edit_message"),
        revision::DELETION => Some("delete with delete_messages"),
        timer::CONTENT_TYPE => Some("choose with set_disappearing"),
        _ => None,
    };
    if let Some(call) = other_call {
        return Err(CoreError::BadContent(call.into()));
    }
    let payload = STANDARD
        .decode(&content.payload_base64)
        .map_err(|e| CoreError::BadContent(format!("the payload is not base64: {e}")))?;
    let typed = Typed {
        content_type: content.content_type,
        payload,
        fallback: content.fallback.as_deref().and_then(non_empty),
        in_reply_to: content.in_reply_to.as_deref().and_then(non_empty),
    };
    check_open(&account, convo_id)?;
    check_can_send()?;
    let _sending = account.lock_sends();
    let timer = timer::current(&account, convo_id);
    let body = content::encode(&typed, timer).map_err(CoreError::BadContent)?;
    check_size(body.len(), anonymity::mix_only())?;
    let message_id = send(&account, convo_id, &body)?;
    tracing::info!("sent a typed message of {} bytes to {convo_id}", body.len());

    let message = message_store::Message {
        message_id: Some(message_id.clone()),
        ..chat_message(convo_id, Direction::Sent, now_ms(), &body)
    };
    account.with_display_mut(|d| {
        // Deleted while it was being sent.
        if !d.state.chats.contains_key(convo_id) {
            return Ok(());
        }
        mark_sending(d, convo_id, &message_id)?;
        record_typed(d, &message, false).map(drop)
    })?;
    Ok(message_id)
}

/// The typed messages of `convo_id` whose `seq` is above `after_seq`, a page at
/// most. Like `get_messages` it has no error channel: a failed read is logged.
pub(crate) fn get_typed_messages(convo: &ConvoHandle, after_seq: i64) -> Vec<TypedMessage> {
    let Ok(account) = accounts::find(convo.account.as_ref()) else {
        return Vec::new();
    };
    typed_messages(&account, &convo.convo_id, after_seq)
}

fn typed_messages(account: &ChatAccount, convo_id: &str, after_seq: i64) -> Vec<TypedMessage> {
    let (page, states) = account.with_display(|d| {
        let page = match d.chat_db.as_ref() {
            Some(chat_db) => persistence::typed_messages(chat_db, convo_id, after_seq, TYPED_PAGE),
            None => Ok(Vec::new()),
        };
        (page, message_states(d, convo_id))
    });
    let mut bytes = 0;
    page.inspect_err(|e| tracing::error!("reading typed messages failed: {e}"))
        .unwrap_or_default()
        .into_iter()
        .take_while(|stored| {
            let wanted = bytes < TYPED_PAGE_BYTES;
            bytes += stored.message.content.len();
            wanted
        })
        .filter_map(|stored| {
            let Body::Typed(typed) = content::read(&stored.message.content) else {
                return None;
            };
            let from_self = stored.message.direction == Direction::Sent;
            let Extras {
                sent,
                reactions,
                revised,
                disappears,
            } = extras(
                account,
                &states,
                (Kind::Typed, stored.seq),
                stored.message.sender_account.as_deref(),
                stored.message.message_id.as_deref(),
                from_self.then_some(stored.delivered),
            );
            Some(TypedMessage {
                seq: stored.seq,
                from_self,
                delivered: sent.status == "delivered",
                status: sent.status.to_owned(),
                delivered_to: sent.delivered_to,
                reactions,
                deleted: revised == Some(Revised::Deleted),
                disappear_after_s: disappears.map_or(0, |d| d.seconds.into()),
                disappears_at_ms: disappears.and_then(|d| d.at_ms),
                content_type: typed.content_type,
                payload_base64: STANDARD.encode(typed.payload),
                fallback: typed.fallback,
                in_reply_to: typed.in_reply_to,
                timestamp_ms: stored.message.timestamp_ms,
                sender: stored.message.sender_account,
                message_id: stored.message.message_id,
            })
        })
        .collect()
}

pub(crate) fn set_conversation_nickname(
    convo: &ConvoHandle,
    nickname: &str,
) -> Result<(), CoreError> {
    let (account, convo_id) = (accounts::find(convo.account.as_ref())?, &convo.convo_id);
    account.with_display_mut(|d| {
        let session = d.state.chats.get_mut(convo_id).ok_or(CoreError::NotFound)?;
        session.nickname = if nickname.is_empty() {
            None
        } else {
            Some(nickname.to_string())
        };
        persist_chat(d, convo_id)
    })?;
    crate::emit_conversation_updated(&account.handle(convo_id));
    Ok(())
}

pub(crate) fn delete_conversation(convo: &ConvoHandle) -> Result<(), CoreError> {
    let (account, convo_id) = (accounts::find(convo.account.as_ref())?, &convo.convo_id);
    account.with_display_mut(|d| {
        let session = d.state.chats.get(convo_id).ok_or(CoreError::NotFound)?;
        // Nothing more arrives for a group the account is out of, except an invite
        // back into it.
        let is_out = session.membership.check_open().is_err();
        let chat_db = d.chat_db.as_mut().ok_or(CoreError::NotInit)?;
        persistence::delete_chat(chat_db, convo_id, is_out)?;
        d.state.chats.remove(convo_id);
        if !is_out {
            d.state.deleted.insert(convo_id.to_owned());
        }
        Ok::<_, CoreError>(())
    })?;
    crate::emit_conversation_deleted(&account.handle(convo_id));
    Ok(())
}

// ── Status ───────────────────────────────────────────────────────────────────

pub(crate) fn status() -> Status {
    let convo_count = accounts::running()
        .iter()
        .map(|account| account.with_display(|d| d.state.chats.len() as i64))
        .sum();
    with_node(|n| Status {
        convo_count,
        delivery_state: n.delivery_state.state.as_str().to_string(),
        detail: n.delivery_state.detail.clone(),
        delivery_adopted: n.delivery_state.adopted,
        anonymity: anonymity::status_str(anonymity::node()).to_owned(),
        private_network: n.private_network.clone(),
        key_in: n.key_in.map_or("", KeyIn::as_str).to_owned(),
    })
}

// ── Inbound-side helpers (called by inbound.rs worker) ───────────────────────

/// Update delivery state and emit a plugin event. No-op if `state` matches
/// the current value.
pub(crate) fn set_delivery_state(n: &mut NodeState, state: DeliveryStateKind, detail: &str) {
    if n.delivery_state.state == state && n.delivery_state.detail == detail {
        return;
    }
    n.delivery_state.state = state;
    n.delivery_state.detail = detail.to_owned();
    let _scope = Scope::Kept.enter();
    // The transitions, not the polling: this returns early while the state
    // stands, so a line here is one thing actually changing.
    match (state, detail) {
        (DeliveryStateKind::Error, _) => tracing::error!("delivery failed: {detail}"),
        (_, "") => tracing::info!("delivery is {}", state.as_str()),
        _ => tracing::info!("delivery is {}: {detail}", state.as_str()),
    }
    crate::emit_delivery_state_changed(state.as_str(), detail, n.delivery_state.adopted);
}

/// Record delivery's `nodeStarted` as the outcome of the start this init
/// dispatched. Every consumer's start reports to every subscriber, so one this
/// init is not waiting for is ignored.
pub(crate) fn record_node_started(n: &mut NodeState, success: bool, message: &str) {
    if !n.delivery_state.starting {
        return;
    }
    n.delivery_state.starting = false;
    if success {
        n.delivery_state.started = true;
        set_delivery_state(n, DeliveryStateKind::Online, "");
    } else {
        set_delivery_state(
            n,
            DeliveryStateKind::Error,
            &format!("delivery_module.start failed: {message}"),
        );
    }
}

/// Record a newly-observed conversation (the client's `ConversationStarted`
/// event) and surface it, classed by `kind`. No-op for a locally-deleted or
/// already-known conversation, except that a history-only one is live again.
/// Called from the event consumer thread; a group first reads its shared
/// metadata under the client lock, then records under the display lock (the
/// two are never held at once).
pub(crate) fn record_conversation_started(
    account: &ChatAccount,
    convo_id: &str,
    kind: ConversationKind,
) {
    // A joiner learns a group's name and roles from the client, not from a local
    // argument; a direct conversation carries none. Read before taking the display
    // lock, as `protocol` is.
    let details = match kind {
        ConversationKind::Group => account
            .with_client(|client| Details::read(client, convo_id))
            .inspect_err(|e| tracing::warn!("reading a group's details: {e}"))
            .ok(),
        ConversationKind::Direct => None,
    };
    let protocol = protocol(account, convo_id);
    let peer = match kind {
        ConversationKind::Direct => roster_peer(account, convo_id),
        ConversationKind::Group => None,
    };
    account.with_display_mut(|d| {
        // libchat retains crypto state across local deletes, so we still observe
        // events for deleted convos.
        if d.state.deleted.contains(convo_id) {
            return;
        }
        // Invited back into a conversation from a previous session.
        if let Some(session) = d.state.chats.get_mut(convo_id) {
            if std::mem::take(&mut session.history_only) {
                session.protocol = protocol;
                if let Some(details) = details {
                    details.apply(session);
                }
                if let Err(e) = persist_chat(d, convo_id) {
                    tracing::error!("saving a conversation failed after an invite back: {e}");
                }
                crate::emit_conversation_updated(&account.handle(convo_id));
            }
            return;
        }
        let mut session = ChatSession {
            protocol,
            peer,
            ..ChatSession::new(convo_id, kind)
        };
        if let Some(details) = details {
            details.apply(&mut session);
        }
        let (name, description) = (session.name.clone(), session.description.clone());
        d.state.chats.insert(convo_id.to_owned(), session);
        crate::emit_conversation_created(
            &account.handle(convo_id),
            false,
            short_label(convo_id),
            kind.as_str(),
            name.as_deref().unwrap_or(""),
            description.as_deref().unwrap_or(""),
        );

        // Event consumer has no caller to return to; log a failed write.
        if let Err(e) = persist_chat(d, convo_id) {
            tracing::error!("saving a conversation failed after it started: {e}");
        }
    });
}

/// The other side of a direct conversation, by who is in it. `None` when that is
/// nobody yet, or several.
fn roster_peer(account: &ChatAccount, convo_id: &str) -> Option<String> {
    let members = account.with_client(|client| client.members(convo_id));
    let members = members
        .inspect_err(|e| tracing::warn!("reading who is in {convo_id}: {e}"))
        .ok()?
        .inspect_err(|e| tracing::warn!("reading who is in {convo_id}: {e}"))
        .ok()?;
    let own = account.address.to_string();
    let others = members.iter().map(|m| m.account.to_string());
    let mut others: BTreeSet<String> = others.filter(|address| *address != own).collect();
    others.pop_first().filter(|_| others.is_empty())
}

/// Record an inbound message (the client's `MessageReceived` event) and surface
/// it. `sender` is the sender's account address, `installation` the key of
/// the installation it sent from, `message_id` libchat's id for the message,
/// `sent_ms` when it was sent, or arrived where that isn't known. A body that
/// isn't text is recorded apart. One that the account wrote on another computer is
/// recorded as its own. No-op for a locally-deleted conversation; an
/// unknown conversation is created defensively (the preceding
/// `ConversationStarted` normally creates it first). What its author made of the
/// message since, and told first, is applied to it. Called from the event consumer
/// thread; takes only the display lock.
pub(crate) fn record_message_received(
    account: &ChatAccount,
    convo_id: &str,
    content: &[u8],
    sender: &str,
    installation: &str,
    message_id: &str,
    sent_ms: u64,
) {
    let own = account.address.to_string();
    account.with_display_mut(|d| {
        if d.state.deleted.contains(convo_id) {
            return;
        }
        tracing::info!(
            "received {} bytes in {convo_id} from {}",
            content.len(),
            short_label(sender)
        );
        let ts = sent_ms;
        let mut chat_changed = !d.state.chats.contains_key(convo_id);
        let session = d
            .state
            .chats
            .entry(convo_id.to_owned())
            // Defensive fallback: ConversationStarted normally creates the session
            // with the real kind and metadata before any message lands here.
            .or_insert_with(|| ChatSession::new(convo_id, ConversationKind::default()));
        let is_own = sender == own;
        let peer_learned =
            session.kind == ConversationKind::Direct && session.peer.is_none() && !is_own;
        if peer_learned {
            session.peer = Some(sender.to_owned());
            chat_changed = true;
        }
        let direction = match is_own {
            true => Direction::Sent,
            false => Direction::Received,
        };
        let handle = account.handle(convo_id);
        let body = content::read(content);
        let chosen = match &body {
            Body::Typed(typed) => timer::read(typed),
            Body::Text(_) => None,
        };
        let own = content::timer(content);
        let revision = match &body {
            Body::Typed(typed) => Revision::read(typed),
            Body::Text(_) => None,
        };
        // Event consumer has no caller to return to; log a failed write.
        let waiting = waiting_revision(d, convo_id, message_id, sender);
        if revision.is_some() || waiting == Some(Waiting::Deletion { is_listed: false }) {
            let saved = match chat_changed {
                true => persist_chat(d, convo_id),
                false => Ok(()),
            };
            let recorded = saved.and_then(|()| match &revision {
                Some(revision) => {
                    revision::record_received(account, d, convo_id, sender, revision, own)
                }
                None => Ok(()),
            });
            if let Err(e) = recorded {
                tracing::error!("recording an inbound edit or deletion failed: {e}");
            }
            if peer_learned {
                crate::emit_conversation_updated(&handle);
            }
            return;
        }
        let is_deleted = matches!(waiting, Some(Waiting::Deletion { .. }));
        let content = match &waiting {
            Some(Waiting::Deletion { .. }) => content::emptied(content),
            Some(Waiting::Edit(text)) => content::reworded(content, text),
            None => content.to_vec(),
        };
        let message = message_store::Message {
            sender_account: (!is_own).then(|| sender.to_owned()),
            sender_installation: Some(installation.to_owned()),
            message_id: non_empty(message_id),
            ..chat_message(convo_id, direction, ts, &content)
        };
        let recorded = match content::read(&content) {
            Body::Text(Text { text, .. }) => {
                let seq = record_message(d, message, chat_changed)
                    .inspect_err(|e| tracing::error!("recording an inbound message failed: {e}"));
                if !is_deleted {
                    crate::emit_message_received(&handle, &text, ts as i64, sender);
                }
                seq.ok().flatten().map(|seq| (Kind::Text, seq))
            }
            Body::Typed(typed) => match Reaction::read(&typed) {
                Some(reaction) => {
                    let recorded = match chat_changed {
                        true => persist_chat(d, convo_id),
                        false => Ok(()),
                    };
                    let recorded = recorded
                        .and_then(|()| record_reaction(account, d, convo_id, sender, &reaction));
                    if let Err(e) = recorded {
                        tracing::error!("recording an inbound reaction failed: {e}");
                    }
                    None
                }
                None => match record_typed(d, &message, chat_changed) {
                    Ok(seq) => {
                        if !is_deleted {
                            crate::emit_typed_message_received(&handle, seq);
                        }
                        Some((Kind::Typed, seq))
                    }
                    Err(e) => {
                        tracing::error!("recording an inbound typed message failed: {e}");
                        None
                    }
                },
            },
        };
        if let (Some(at), Some(waiting)) = (recorded, waiting) {
            let settled = settle_revision(d, convo_id, message_id, sender, at, &waiting);
            if let Err(e) = settled {
                tracing::error!("noting an edit or deletion as made failed: {e}");
            }
            crate::emit_message_changed(&handle, message_id);
        }
        if let (true, Some((kind, seq)), Some(db)) = (is_own, recorded, d.chat_db.as_ref()) {
            // It was sent, which is when the time of one's own starts.
            if let Err(e) = persistence::start_timer(db, kind, seq) {
                tracing::error!("noting when a message disappears failed: {e}");
            }
        }
        let chosen = chosen.or(own);
        let adopted = chosen.is_some_and(|timer| timer::adopt(d, convo_id, timer));
        if peer_learned || adopted {
            crate::emit_conversation_updated(&handle);
        }
    });
}

/// What the account at `sender` made of the message `message_id` before it came. A
/// failed read is logged.
fn waiting_revision(
    d: &Display,
    convo_id: &str,
    message_id: &str,
    sender: &str,
) -> Option<Waiting> {
    let chat_db = d.chat_db.as_ref()?;
    persistence::waiting_revision(chat_db, convo_id, message_id, sender)
        .inspect_err(|e| tracing::error!("reading what became of a message failed: {e}"))
        .ok()
        .flatten()
}

/// Notes that the message recorded at `at` is as `waiting` has it.
fn settle_revision(
    d: &Display,
    convo_id: &str,
    message_id: &str,
    sender: &str,
    (kind, seq): (Kind, i64),
    waiting: &Waiting,
) -> Result<(), CoreError> {
    let chat_db = d.chat_db.as_ref().ok_or(CoreError::NotInit)?;
    match waiting {
        Waiting::Edit(_) => persistence::settle_edit(chat_db, convo_id, message_id, sender)?,
        Waiting::Deletion { .. } => persistence::start_timer(chat_db, kind, seq)?,
    }
    Ok(())
}

/// Surface a group roster change (the client's `ConversationMembersChanged`
/// event), which can change the account's role: once the last admin is gone,
/// everybody is one. No-op for a locally-deleted or unknown conversation. Like the
/// next two it is called from the event consumer thread.
pub(crate) fn record_members_changed(account: &ChatAccount, convo_id: &str) {
    if !group::is_listed(account, convo_id) {
        return;
    }
    let is_news = group::refresh(account, convo_id);
    let handle = account.handle(convo_id);
    crate::emit_members_changed(&handle);
    if is_news {
        crate::emit_conversation_updated(&handle);
    }
}

/// Surface a conversation's new status (the client's
/// `ConversationStatusChanged` event). "closed" says that the account is out of the
/// group, which its conversation reads back by then.
pub(crate) fn record_conversation_status_changed(
    account: &ChatAccount,
    convo_id: &str,
    status: ConvoStatus,
) {
    if !group::is_listed(account, convo_id) {
        return;
    }
    let handle = account.handle(convo_id);
    if group::refresh(account, convo_id) {
        crate::emit_conversation_updated(&handle);
    }
    crate::emit_conversation_status_changed(&handle, status::status_str(status));
}

/// Surface that this installation was brought back into a conversation (the
/// client's `ConversationRejoined` event): repaired, or invited again after it left
/// or was removed. One that was deleted in between is a new one.
pub(crate) fn record_conversation_rejoined(account: &ChatAccount, convo_id: &str) {
    if !group::is_listed(account, convo_id) {
        record_conversation_started(account, convo_id, ConversationKind::Group);
        return;
    }
    let handle = account.handle(convo_id);
    if group::refresh(account, convo_id) {
        crate::emit_conversation_updated(&handle);
    }
    crate::emit_conversation_rejoined(&handle);
}

/// Record that the network took a message this installation sent (the client's
/// `MessageSent` event), and surface it. Like the next two it is called from the
/// event consumer thread, takes only the display lock once the send that is under
/// way is recorded, and does nothing for an id this installation holds no message
/// under, such as a deleted conversation's.
pub(crate) fn record_message_sent(account: &ChatAccount, convo_id: &str, message_id: &str) {
    record_send(account, convo_id, message_id, "sent", |d| {
        match &d.chat_db {
            Some(chat_db) => persistence::mark_sent(chat_db, convo_id, message_id),
            None => Ok(false),
        }
    });
}

/// Record that delivery gave up on a message this installation sent (the client's
/// `MessageFailed` event), and surface it.
pub(crate) fn record_message_failed(
    account: &ChatAccount,
    convo_id: &str,
    message_id: &str,
    reason: &str,
) {
    record_send(account, convo_id, message_id, "failed", |d| {
        match &d.chat_db {
            Some(chat_db) => {
                let is_news = persistence::mark_failed(chat_db, convo_id, message_id)?;
                if is_news {
                    let of = revised_by(d, convo_id, message_id);
                    let of = of.as_deref().unwrap_or(message_id);
                    crate::emit_message_failed(&account.handle(convo_id), of, reason);
                }
                Ok(is_news)
            }
            None => Ok(false),
        }
    });
}

/// Record that another member received a message this installation sent (the
/// client's `MessageDelivered` and `MessageAcked` events), and surface it.
pub(crate) fn record_message_delivered(account: &ChatAccount, convo_id: &str, message_id: &str) {
    record_send(account, convo_id, message_id, "delivered", |d| {
        // An acknowledgement of one of several messages does not say which.
        if sent_under(d, convo_id, message_id).unwrap_or(0) > 1 {
            return Ok(false);
        }
        let is_news = mark_delivered(d, convo_id, message_id)?;
        if is_news && revised_by(d, convo_id, message_id).is_none() {
            crate::emit_message_delivered(&account.handle(convo_id), message_id);
        }
        Ok(is_news)
    });
}

/// The message whose edit or deletion went out as `sent_as`. A failed read is
/// logged.
fn revised_by(d: &Display, convo_id: &str, sent_as: &str) -> Option<String> {
    let chat_db = d.chat_db.as_ref()?;
    persistence::revised_by(chat_db, convo_id, sent_as)
        .inspect_err(|e| tracing::error!("reading what a message changed failed: {e}"))
        .ok()
        .flatten()
}

/// Records with `mark` that a sent message's status is now `status`, and raises
/// `message_status_changed` if that is news. Of one that was edited or deleted, that
/// is the status of what told the others.
fn record_send(
    account: &ChatAccount,
    convo_id: &str,
    message_id: &str,
    status: &str,
    mark: impl FnOnce(&mut Display) -> rusqlite::Result<bool>,
) {
    drop(account.lock_sends());
    account.with_display_mut(|d| match mark(d) {
        Ok(true) => {
            let of = revised_by(d, convo_id, message_id);
            let of = of.as_deref().unwrap_or(message_id);
            let states = message_states(d, convo_id);
            let status = match states.carriers(Some(of)).is_empty() {
                true => status,
                false => states.sent(Some(of), false).status,
            };
            crate::emit_message_status_changed(&account.handle(convo_id), of, status)
        }
        Ok(false) => {}
        Err(e) => tracing::error!("recording that a message is {status} failed: {e}"),
    });
}

/// Mark a sent message delivered in `chat.db` and in its chat's list. `false`
/// for one already marked, and for an id this installation holds no message
/// under, such as a commit's.
fn mark_delivered(d: &mut Display, convo_id: &str, message_id: &str) -> rusqlite::Result<bool> {
    let Some(session) = d.state.chats.get_mut(convo_id) else {
        return Ok(false);
    };
    // Whoever has a message of a direct conversation is its peer. A group's is
    // not named.
    let peer = session.peer.as_deref();
    let peer = peer.filter(|_| session.kind == ConversationKind::Direct);
    let stored = match d.chat_db.as_mut() {
        Some(chat_db) => persistence::mark_delivered(chat_db, convo_id, message_id, peer)?,
        None => false,
    };
    let mut shown = session.messages.iter_mut();
    if let Some(message) = shown.find(|m| m.message_id.as_deref() == Some(message_id)) {
        message.delivered = true;
    }
    Ok(stored)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use account_log::{AccountAddr, SignedAccountLog};

    use std::path::PathBuf;

    use super::*;

    const KEY: &str = "rust-chat-test";

    fn preset(name: &str) -> Network {
        Network::Preset(name.into())
    }

    #[test]
    fn delivery_config_without_a_file_uses_the_preset() {
        let node = delivery_config(&preset("logos.dev"), None, None).unwrap();
        let config: serde_json::Value = serde_json::from_str(&node.json).unwrap();
        assert_eq!(config["mode"], "Core");
        assert_eq!(config["preset"], "logos.dev");
        assert_eq!(config["messagingOverrides"]["logLevel"], "ERROR");
        assert_eq!(node.source, "preset logos.dev");
    }

    fn level_in(node: &NodeConfig) -> Option<String> {
        let config: serde_json::Value = serde_json::from_str(&node.json).unwrap();
        config["messagingOverrides"]["anonymityLevel"]
            .as_str()
            .map(str::to_owned)
    }

    #[test]
    fn delivery_config_states_the_level_asked_for() {
        for (asked, name) in [
            (Anonymity::Off, "None"),
            (Anonymity::Preferred, "Preferred"),
            (Anonymity::Required, "Required"),
        ] {
            let node = delivery_config(&preset("logos.test"), Some(asked), None).unwrap();
            assert_eq!(level_in(&node).as_deref(), Some(name));
            assert_eq!(node.anonymity, Some(asked));
        }
    }

    #[test]
    fn delivery_config_without_a_level_keeps_the_networks_own() {
        for preset in ["logos.test", "logos.dev"] {
            let node = delivery_config(&self::preset(preset), None, None).unwrap();
            assert_eq!(level_in(&node).as_deref(), Some("Preferred"));
            assert_eq!(node.anonymity, Some(Anonymity::Preferred));
        }
        let node = delivery_config(&preset("status.prod"), None, None).unwrap();
        assert_eq!(level_in(&node), None);
        assert_eq!(node.anonymity, None);
    }

    /// The file is passed on as it is, so what it states is what counts.
    #[test]
    fn delivery_config_file_decides_the_level() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("delivery.json");
        for (file, anonymity) in [
            (
                r#"{"messagingOverrides":{"anonymityLevel":"Required"}}"#,
                Some(Anonymity::Required),
            ),
            (
                r#"{"messagingOverrides":{"anonymityLevel":"None"}}"#,
                Some(Anonymity::Off),
            ),
            (r#"{"messagingOverrides":{"mix":true}}"#, None),
        ] {
            std::fs::write(&path, file).unwrap();
            let node = delivery_config(
                &preset("logos.test"),
                Some(Anonymity::Required),
                path.to_str(),
            );
            assert_eq!(node.unwrap().anonymity, anonymity, "{file}");
        }
    }

    #[test]
    fn a_text_over_the_mix_limit_is_refused_with_the_limit() {
        let fits = "x".repeat(mix_parts::MAX_TEXT);
        let larger = "x".repeat(mix_parts::MAX_TEXT + 1);
        assert!(check_size(fits.len(), true).is_ok());
        assert!(check_size(larger.len(), false).is_ok());
        let reason = check_size(larger.len(), true).unwrap_err().to_string();
        assert!(
            reason.contains(&mix_parts::MAX_TEXT.to_string()),
            "{reason}"
        );
    }

    #[test]
    fn delivery_config_file_takes_precedence_over_the_preset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("delivery.json");
        let file = r#"{"mode":"Core","messagingOverrides":{"cluster-id":42,"entry-node":["/ip4/127.0.0.1/tcp/30303/p2p/16Uiu2"]}}"#;
        std::fs::write(&path, file).unwrap();
        let path = path.to_str().unwrap();

        let node = delivery_config(&preset("logos.test"), None, Some(path)).unwrap();
        let config: serde_json::Value = serde_json::from_str(&node.json).unwrap();
        assert_eq!(
            config,
            serde_json::from_str::<serde_json::Value>(file).unwrap()
        );
        assert_eq!(node.source, format!("config file {path}"));
    }

    #[test]
    fn delivery_config_file_must_hold_a_json_object() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.json");
        let invalid = dir.path().join("invalid.json");
        let array = dir.path().join("array.json");
        std::fs::write(&invalid, "{ not json").unwrap();
        std::fs::write(&array, "[1, 2]").unwrap();

        for path in [&missing, &invalid, &array] {
            let err = delivery_config(&preset("logos.test"), None, path.to_str()).unwrap_err();
            assert!(err.starts_with(DELIVERY_CONFIG_PATH_ENV), "{err}");
        }
    }

    #[test]
    fn registry_url_falls_back_to_devnet() {
        let logos = preset("logos.dev");
        assert_eq!(registry_url(&logos, None), DEFAULT_REGISTRY_URL);
        assert_eq!(
            registry_url(&logos, Some("https://kc.example.org".into())),
            "https://kc.example.org"
        );
    }

    #[test]
    fn a_private_network_is_used_whatever_the_environment_names() {
        let family = crate::network::tests::family();
        let network = Network::from_config(None, Some(family.clone())).unwrap();
        let elsewhere = Some("https://kc.example.org".into());
        assert_eq!(registry_url(&network, elsewhere), family.directory);

        let node = delivery_config(&network, None, Some("/elsewhere.json")).unwrap();
        let config: serde_json::Value = serde_json::from_str(&node.json).unwrap();
        assert_eq!(config.get("preset"), None);
        let own = &config["messagingOverrides"];
        assert_eq!(own["clusterId"], family.cluster_id);
        assert_eq!(own["entryNodes"], serde_json::json!(family.entry_nodes));
        assert_eq!(own["storenode"], family.store_node);
        assert_eq!(own["discv5Discovery"], false);
        assert_eq!(node.anonymity, Some(Anonymity::Off));
        assert!(!node.source.contains("secret"));
    }

    /// One registry that every launch reads and publishes to.
    #[derive(Clone, Default)]
    struct Registry(Arc<Mutex<HashMap<AccountAddr, SignedAccountLog>>>);

    impl AccountProvider for Registry {
        type Error = String;
        fn fetch(&self, addr: &AccountAddr) -> Result<Option<SignedAccountLog>, String> {
            Ok(self.0.lock().unwrap().get(addr).cloned())
        }
    }

    impl AccountPublisher for Registry {
        type Error = String;
        fn publish(&mut self, addr: &AccountAddr, log: &SignedAccountLog) -> Result<(), String> {
            log.verify(addr).map_err(|e| e.to_string())?;
            self.0.lock().unwrap().insert(addr.clone(), log.clone());
            Ok(())
        }
    }

    /// A registry that cannot be reached.
    #[derive(Clone)]
    struct Unreachable;

    impl AccountProvider for Unreachable {
        type Error = String;
        fn fetch(&self, _: &AccountAddr) -> Result<Option<SignedAccountLog>, String> {
            Err("unreachable".into())
        }
    }

    impl AccountPublisher for Unreachable {
        type Error = String;
        fn publish(&mut self, _: &AccountAddr, _: &SignedAccountLog) -> Result<(), String> {
            Err("unreachable".into())
        }
    }

    fn chat_signers(
        registry: &Registry,
        addr: &AccountAddr,
    ) -> (Vec<Ed25519VerifyingKey>, Vec<Ed25519VerifyingKey>) {
        let log = registry.fetch(addr).unwrap().unwrap().verify(addr).unwrap();
        (log.chat_signers(), log.revoked_chat_signers())
    }

    #[test]
    fn a_restart_keeps_the_account_and_its_installation() {
        let dir = tempfile::tempdir().unwrap();
        let chat_db = persistence::open(&dir.path().join("chat.db"), KEY).unwrap();
        let mut store = SqliteStore::in_memory();
        let registry = Registry::default();

        let mut first = start_installation(&chat_db, &mut store, registry.clone()).unwrap();
        let addr = first.account.addr();
        first
            .account
            .update()
            .set_display_name("Saro")
            .publish()
            .unwrap();
        let log = registry.fetch(&addr).unwrap();

        let second = start_installation(&chat_db, &mut store, registry.clone()).unwrap();

        assert_eq!(second.account.addr(), addr);
        assert_eq!(second.name, "Saro");
        let key = |start: &Start<Registry>| start.installation.signer_key().clone();
        assert!(key(&second) == key(&first));
        assert_eq!(registry.fetch(&addr).unwrap(), log, "nothing to publish");

        // And without the registry, by what it was last told.
        let offline = start_installation(&chat_db, &mut store, Unreachable).unwrap();
        assert!(offline.installation.signer_key() == second.installation.signer_key());
        assert_eq!(offline.name, "Saro");
    }

    /// A profile from before installations were kept: its log endorses the one of
    /// the last launch, whose key is gone.
    #[test]
    fn an_installation_that_was_not_kept_is_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let chat_db = persistence::open(&dir.path().join("chat.db"), KEY).unwrap();
        let registry = Registry::default();
        let start = || {
            let mut store = SqliteStore::in_memory();
            start_installation(&chat_db, &mut store, registry.clone()).unwrap()
        };

        let addr = start().account.addr();
        let (endorsed, _) = chat_signers(&registry, &addr);
        start();
        let (now_endorsed, now_revoked) = chat_signers(&registry, &addr);
        assert_eq!(now_revoked, endorsed);
        assert_eq!(now_endorsed.len(), 1);
        assert_ne!(now_endorsed, endorsed);

        // The log now holds a revoke, and the next one still names the right entry.
        start();
        let (last_endorsed, last_revoked) = chat_signers(&registry, &addr);
        assert_eq!(last_revoked, [endorsed, now_endorsed].concat());
        assert_eq!(last_endorsed.len(), 1);
        assert!(!last_revoked.contains(&last_endorsed[0]));
    }

    #[test]
    fn a_launch_that_cannot_publish_keeps_the_account_it_made() {
        let dir = tempfile::tempdir().unwrap();
        let chat_db = persistence::open(&dir.path().join("chat.db"), KEY).unwrap();
        let mut store = SqliteStore::in_memory();

        assert!(start_installation(&chat_db, &mut store, Unreachable).is_err());
        let seed = persistence::account_seed(&chat_db).unwrap().expect("kept");
        assert!(
            Installation::load(&store).unwrap().is_none(),
            "one that no one endorsed"
        );

        let start = start_installation(&chat_db, &mut store, Registry::default()).unwrap();
        let kept = AccountAddr::from(&Ed25519SigningKey::from_seed(&seed).verifying_key());
        assert_eq!(start.account.addr(), kept);
    }

    fn direct_chat(chat_id: &str) -> ChatSession {
        ChatSession::new(chat_id, ConversationKind::Direct)
    }

    /// An account with no client, for what only its display holds.
    fn account() -> ChatAccount {
        let address = AccountAddr::from(&Ed25519SigningKey::generate().verifying_key());
        let home = Home::Primary(PathBuf::new());
        ChatAccount::new(address, home, None, Display::default())
    }

    #[test]
    fn recorded_messages_read_back_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chat.db");
        let mut d = Display {
            chat_db: Some(persistence::open(&path, KEY).unwrap()),
            ..Display::default()
        };
        d.state
            .chats
            .insert("convo-1".into(), direct_chat("convo-1"));
        record_message(
            &mut d,
            chat_message("convo-1", Direction::Sent, 1, b"hi raya"),
            true,
        )
        .unwrap();
        let received = message_store::Message {
            sender_account: Some("raya-account".into()),
            sender_installation: Some("raya-device".into()),
            ..chat_message("convo-1", Direction::Received, 2, b"hi saro")
        };
        record_message(&mut d, received, false).unwrap();
        drop(d);

        let state = persistence::load_state(&persistence::open(&path, KEY).unwrap()).unwrap();

        let read_back: Vec<_> = state.chats["convo-1"]
            .messages
            .iter()
            .map(|m| {
                (
                    m.from_self,
                    m.content.as_str(),
                    m.timestamp_ms,
                    m.sender.as_deref(),
                )
            })
            .collect();
        assert_eq!(
            read_back,
            [
                (true, "hi raya", 1, None),
                (false, "hi saro", 2, Some("raya-account")),
            ]
        );
    }

    #[test]
    fn a_sent_message_is_marked_delivered_once_and_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chat.db");
        let mut d = Display {
            chat_db: Some(persistence::open(&path, KEY).unwrap()),
            ..Display::default()
        };
        d.state
            .chats
            .insert("convo-1".into(), direct_chat("convo-1"));
        let sent = message_store::Message {
            message_id: Some("msg-1".into()),
            ..chat_message("convo-1", Direction::Sent, 1, b"hi raya")
        };
        record_message(&mut d, sent, true).unwrap();

        assert!(!mark_delivered(&mut d, "convo-1", "a-commit").unwrap());
        assert!(mark_delivered(&mut d, "convo-1", "msg-1").unwrap());
        assert!(!mark_delivered(&mut d, "convo-1", "msg-1").unwrap());
        assert!(d.state.chats["convo-1"].messages[0].delivered);
        drop(d);

        let state = persistence::load_state(&persistence::open(&path, KEY).unwrap()).unwrap();
        let message = &state.chats["convo-1"].messages[0];
        assert_eq!(message.message_id.as_deref(), Some("msg-1"));
        assert!(message.delivered);
    }

    #[test]
    fn debug_data_names_the_account_of_each_known_signer() {
        let mut data: DebugData = serde_json::from_str(
            r#"{"epoch": 4, "members": [{"signer": "aa", "sync": "synced"}, {"signer": "bb", "sync": "unconfirmed"}]}"#,
        )
        .unwrap();
        name_accounts(&mut data, &[("aa".into(), "raya".into())]);
        assert_eq!(
            serde_json::Value::Object(data),
            serde_json::json!({"epoch": 4, "members": [
                {"signer": "aa", "sync": "synced", "account": "raya"},
                {"signer": "bb", "sync": "unconfirmed"},
            ]})
        );
    }

    #[test]
    fn a_history_only_group_invited_back_is_live() {
        const CONVO: &str = "history-only-group";
        let saro = account();
        saro.with_display_mut(|d| {
            d.state.chats.insert(
                CONVO.into(),
                ChatSession {
                    kind: ConversationKind::Group,
                    history_only: true,
                    ..direct_chat(CONVO)
                },
            )
        });

        record_conversation_started(&saro, CONVO, ConversationKind::Group);

        assert_eq!(
            saro.with_display(|d| d.state.chats.get(CONVO).map(|s| s.history_only)),
            Some(false)
        );
    }

    #[test]
    fn a_direct_conversation_reports_the_peer_its_first_message_came_from() {
        const CONVO: &str = "incoming-direct";
        let saro = account();
        saro.with_display_mut(|d| d.state.chats.insert(CONVO.into(), direct_chat(CONVO)));

        record_message_received(
            &saro,
            CONVO,
            b"hi saro",
            "raya-account",
            "raya-device",
            "m1",
            1,
        );

        let peer = conversations(&saro)
            .into_iter()
            .find(|c| c.convo_id == CONVO)
            .and_then(|c| c.peer);
        assert_eq!(peer.as_deref(), Some("raya-account"));
    }

    #[test]
    fn an_inbound_typed_message_is_read_apart_from_the_text() {
        const CONVO: &str = "incoming-typed";
        let dir = tempfile::tempdir().unwrap();
        let saro = account();
        saro.with_display_mut(|d| {
            d.chat_db = Some(persistence::open(&dir.path().join("chat.db"), KEY).unwrap());
            d.state.chats.insert(CONVO.into(), direct_chat(CONVO));
        });
        let image = content::encode(
            &Typed {
                content_type: "image/webp".into(),
                payload: vec![0xFF, 0x00],
                fallback: Some("sent an image".into()),
                in_reply_to: None,
            },
            None,
        )
        .unwrap();

        record_message_received(
            &saro,
            CONVO,
            b"look",
            "raya-account",
            "raya-device",
            "m1",
            1,
        );
        record_message_received(&saro, CONVO, &image, "raya-account", "raya-device", "m2", 2);

        let listed = conversations(&saro)
            .into_iter()
            .find(|c| c.convo_id == CONVO)
            .unwrap();
        assert_eq!(listed.message_count, 1);
        assert_eq!(listed.preview.as_deref(), Some("look"));
        let typed = typed_messages(&saro, CONVO, 0);
        assert_eq!(typed.len(), 1);
        assert_eq!(typed[0].content_type, "image/webp");
        assert_eq!(typed[0].payload_base64, "/wA=");
        assert_eq!(typed[0].fallback.as_deref(), Some("sent an image"));
        assert_eq!(typed[0].sender.as_deref(), Some("raya-account"));
        assert_eq!(typed[0].message_id.as_deref(), Some("m2"));
        assert!(typed_messages(&saro, CONVO, typed[0].seq).is_empty());
    }

    #[test]
    fn only_a_delivery_that_never_started_is_retried() {
        with_node_mut(|n| {
            n.delivery_state = DeliveryState::initialising();
            set_delivery_state(n, DeliveryStateKind::Error, "createNode failed");
        });

        assert!(claim_delivery_retry());
        assert_eq!(
            with_node(|n| n.delivery_state.state),
            DeliveryStateKind::Initialising
        );
        assert!(
            !claim_delivery_retry(),
            "a retry in flight is not claimed twice"
        );

        with_node_mut(|n| {
            n.delivery_state.started = true;
            set_delivery_state(n, DeliveryStateKind::Error, "connection lost");
        });
        assert!(
            !claim_delivery_retry(),
            "a started node reconnects on its own"
        );
    }

    fn display_starting() -> NodeState {
        NodeState {
            delivery_state: DeliveryState {
                starting: true,
                ..DeliveryState::initialising()
            },
            ..NodeState::default()
        }
    }

    #[test]
    fn online_comes_with_the_node_started() {
        let mut n = display_starting();

        record_node_started(&mut n, true, "");

        assert_eq!(n.delivery_state.state, DeliveryStateKind::Online);
        assert!(n.delivery_state.started);
        assert!(!n.delivery_state.starting);
    }

    #[test]
    fn a_failed_start_is_an_error_before_the_node_started() {
        let mut n = display_starting();

        record_node_started(&mut n, false, "relay unavailable");

        assert_eq!(
            (n.delivery_state.state, n.delivery_state.detail.as_str()),
            (
                DeliveryStateKind::Error,
                "delivery_module.start failed: relay unavailable"
            )
        );
        assert!(!n.delivery_state.started, "so the next init retries it");
    }

    #[test]
    fn a_start_this_init_does_not_wait_for_is_ignored() {
        let mut n = NodeState {
            delivery_state: DeliveryState::initialising(),
            ..NodeState::default()
        };
        record_node_started(&mut n, true, "");
        assert_eq!(n.delivery_state.state, DeliveryStateKind::Initialising);

        n.delivery_state.starting = true;
        record_node_started(&mut n, true, "");
        record_node_started(&mut n, false, "another consumer's start failed");
        assert_eq!(n.delivery_state.state, DeliveryStateKind::Online);
    }
}
