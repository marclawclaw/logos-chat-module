//! Several accounts in one module, with real clients: over a node with no peers,
//! and a contact registry on a local port.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::ffi::{c_char, c_void, CStr};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use logos_generic_chat::{ChangeFailure, GroupChange, InvitePolicy, Role};
use serde_json::{json, Value};
use tempfile::TempDir;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::SubscriberExt;

use super::*;
use crate::actions::{
    create_conversation, create_group_conversation, delete_conversation, get_messages,
    get_typed_messages, list_conversations, list_group_members, resend_message, send_message,
    send_reply, send_typed_message, set_conversation_nickname, set_display_name, set_reaction,
};
use crate::anonymity::{self, Anonymity};
use crate::delivery::{delivery_info, Answer};
use crate::group;
use crate::mix_parts;
use crate::revision;
use crate::timer;
use crate::{Conversation, Message, TypedContent};

const TIMEOUT: Duration = Duration::from_secs(20);

/// The accounts are the process's, so the tests that run some take turns.
static TURN: Mutex<()> = Mutex::new(());

// ── No host ──────────────────────────────────────────────────────────────────

/// The protocol library a host links in, which has no module to call: a client
/// that runs for real calls it where the accounts' [`Node`] is not in between.
mod protocol {
    use std::ffi::{c_int, c_void};
    use std::ptr::null_mut;

    #[no_mangle]
    extern "C" fn lp_client_create(
        _: *const c_void,
        _: *const c_void,
        _: *const c_void,
        _: *const c_void,
    ) -> *mut c_void {
        null_mut()
    }

    /// The rest take the client or subscription nothing here hands out.
    macro_rules! never_called {
        ($($name:ident -> $ret:ty = $value:expr;)*) => {$(
            #[no_mangle]
            extern "C" fn $name() -> $ret {
                $value
            }
        )*};
    }

    never_called! {
        lp_client_destroy -> () = ();
        lp_client_set_subscription_status_cb -> c_int = -1;
        lp_invoke_async -> c_int = -1;
        lp_subscribe -> *mut c_void = null_mut();
        lp_unsubscribe -> () = ();
    }
}

// ── A contact registry ───────────────────────────────────────────────────────

/// Keeps what is posted to a path, and answers 403 on the paths it refuses.
#[derive(Clone, Default)]
struct Registry {
    held: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    refused: Arc<Mutex<HashSet<String>>>,
}

impl Registry {
    /// Serves this registry for the rest of the process. Returns its URL.
    fn serve(&self) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let registry = self.clone();
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let registry = registry.clone();
                thread::spawn(move || registry.answer(stream));
            }
        });
        url
    }

    fn answer(&self, stream: TcpStream) -> io::Result<()> {
        let mut reader = BufReader::new(stream.try_clone()?);
        let mut request = String::new();
        reader.read_line(&mut request)?;
        let mut words = request.split_whitespace();
        let (method, path) = (words.next().unwrap(), words.next().unwrap().to_owned());
        let mut length = 0;
        loop {
            let mut header = String::new();
            reader.read_line(&mut header)?;
            if header.trim().is_empty() {
                break;
            }
            if let Some(value) = header.to_lowercase().strip_prefix("content-length:") {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body)?;

        let (status, answer) = if self.refused.lock().unwrap().contains(&path) {
            ("403 Forbidden", Vec::new())
        } else if method == "POST" {
            // A key package is posted to one path and read at its device's.
            let at = match path.as_str() {
                "/v0/keypackage" => {
                    let posted: Value = serde_json::from_slice(&body).unwrap();
                    format!("{path}/{}", posted["device_id"].as_str().unwrap())
                }
                _ => path,
            };
            self.held.lock().unwrap().insert(at, body);
            ("200 OK", Vec::new())
        } else {
            match self.held.lock().unwrap().get(&path) {
                Some(held) => ("200 OK", held.clone()),
                None => ("404 Not Found", Vec::new()),
            }
        };
        let mut stream = stream;
        write!(
            stream,
            "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            answer.len()
        )?;
        stream.write_all(&answer)
    }

    fn refuse(&self, address: &str) {
        let path = format!("/v1/account/{address}");
        self.refused.lock().unwrap().insert(path);
    }

    fn accept_all(&self) {
        self.refused.lock().unwrap().clear();
    }
}

// ── The network ──────────────────────────────────────────────────────────────

/// The nodes of a test and the Store node they share, which outlive a restart.
#[derive(Clone, Default)]
struct Network {
    stored: Arc<Mutex<Vec<MessageReceivedEvent>>>,
    nodes: Arc<Mutex<Vec<(usize, Routes)>>>,
    /// Whether the Store node answers.
    store_is_down: Arc<AtomicBool>,
    /// What delivery_module says its node is.
    peer_id: Arc<Mutex<String>>,
}

const PEER_ID: &str = "16Uiu2a";

/// How many messages a page of the Store node holds.
const STORE_PAGE: usize = 2;

impl Network {
    /// What `node` sends: kept, and heard by every other node that is up.
    fn send(&self, node: usize, topic: &str, payload: Vec<u8>) -> String {
        let sent_ms = crate::module::now_ms();
        let message = {
            let mut stored = self.stored.lock().unwrap();
            let message = MessageReceivedEvent {
                message_hash: format!("0x{:08x}", stored.len() + 1),
                content_topic: topic.to_owned(),
                payload,
                source: "live".to_owned(),
                timestamp: sent_ms as i64 * 1_000_000,
            };
            stored.push(message.clone());
            message
        };
        let others: Vec<Routes> = {
            let nodes = self.nodes.lock().unwrap();
            let others = nodes.iter().filter(|(id, _)| *id != node);
            others.map(|(_, routes)| routes.clone()).collect()
        };
        for routes in others {
            routes.deliver(&message);
        }
        message.message_hash
    }

    /// A page of what `query` asks for, by hash or by topics and range.
    fn answer(&self, query: &Value) -> Value {
        let is_asked_for = |m: &MessageReceivedEvent| {
            if let Some(hashes) = query["messageHashes"].as_array() {
                return hashes.contains(&json!(m.message_hash));
            }
            let topics = query["contentTopics"].as_array().unwrap();
            let (start, end) = (&query["timeStart"], &query["timeEnd"]);
            let (start, end) = (start.as_i64().unwrap(), end.as_i64().unwrap());
            assert!(topics.len() <= 10 && end - start <= 24 * 3_600_000_000_000);
            topics.contains(&json!(m.content_topic)) && (start..end).contains(&m.timestamp)
        };
        let after = query["paginationCursor"].as_str().unwrap_or_default();
        let found: Vec<Value> = self
            .stored
            .lock()
            .unwrap()
            .iter()
            .filter(|m| is_asked_for(m) && *m.message_hash > *after)
            .map(|m| {
                json!({"messageHash": m.message_hash, "message": {
                    "payload": STANDARD.encode(&m.payload),
                    "contentTopic": m.content_topic,
                    "timestamp": m.timestamp,
                }})
            })
            .collect();
        let page = &found[..found.len().min(STORE_PAGE)];
        let more = found.len() > STORE_PAGE;
        let cursor = more.then(|| page[STORE_PAGE - 1]["messageHash"].clone());
        Value::String(json!({"messages": page, "paginationCursor": cursor}).to_string())
    }
}

/// Like delivery_module's, it reports nothing of what it is sent back, and
/// refuses it while `refusing`.
#[derive(Debug)]
struct TestNode {
    subscribed: Arc<Mutex<BTreeSet<String>>>,
    refusing: Arc<AtomicBool>,
    calls: Sender<(Call, Answer)>,
}

#[derive(Debug)]
enum Call {
    Send(String, Vec<u8>),
    RefusedSend,
    PeerId,
    StoreNodes,
    StoreQuery(Value),
    Other,
}

impl Node for TestNode {
    fn send(&self, topic: &str, payload: &[u8], answer: Answer) {
        let call = match self.refusing.load(Ordering::SeqCst) {
            true => Call::RefusedSend,
            false => Call::Send(topic.to_owned(), payload.to_owned()),
        };
        let _ = self.calls.send((call, answer));
    }

    fn subscribe(&self, topic: &str, answer: Answer) {
        self.subscribed.lock().unwrap().insert(topic.to_owned());
        let _ = self.calls.send((Call::Other, answer));
    }

    fn unsubscribe(&self, topic: &str, answer: Answer) {
        self.subscribed.lock().unwrap().remove(topic);
        let _ = self.calls.send((Call::Other, answer));
    }

    fn info(&self, id: &str, answer: Answer) {
        let call = match id {
            "StoreNodes" => Call::StoreNodes,
            "PeerId" => Call::PeerId,
            other => panic!("asked for {other}"),
        };
        let _ = self.calls.send((call, answer));
    }

    fn store_query(&self, query: &str, _: &str, answer: Answer) {
        let query = serde_json::from_str(query).unwrap();
        let _ = self.calls.send((Call::StoreQuery(query), answer));
    }
}

fn succeeded(value: Value) -> Result<Value, logos_rust_sdk::LogosError> {
    Ok(json!({ "success": true, "value": value, "error": null }))
}

fn refused(reason: &str) -> Result<Value, logos_rust_sdk::LogosError> {
    Ok(json!({ "success": false, "error": reason }))
}

/// One node on the network, with the bridge's part and delivery_module's.
struct Link {
    wiring: Wiring,
    subscribed: Arc<Mutex<BTreeSet<String>>>,
    refusing: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    carrier: Option<JoinHandle<()>>,
}

impl Link {
    fn new(dir: &Path, registry_url: &str, network: &Network) -> Self {
        static NODES: AtomicUsize = AtomicUsize::new(0);
        let id = NODES.fetch_add(1, Ordering::SeqCst);
        let (calls_tx, calls_rx) = crossbeam_channel::unbounded();
        let subscribed = Arc::new(Mutex::new(BTreeSet::new()));
        let refusing = Arc::new(AtomicBool::new(false));
        let node = Arc::new(TestNode {
            subscribed: subscribed.clone(),
            refusing: refusing.clone(),
            calls: calls_tx,
        });
        let key = StoreKey::in_file(dir);
        let (wiring, ends) = Wiring::new(dir.to_owned(), key, registry_url.to_owned(), node);
        let routes = wiring.routes.clone();
        network.nodes.lock().unwrap().push((id, routes));
        let stop = Arc::new(AtomicBool::new(false));
        let carrier = thread::spawn({
            let (stop, network, live) = (stop.clone(), network.clone(), wiring.live.clone());
            move || {
                while !stop.load(Ordering::SeqCst) {
                    carry(id, &network, &calls_rx, &ends);
                    live.set(true, true);
                }
                network.nodes.lock().unwrap().retain(|(n, _)| *n != id);
            }
        });
        Self {
            wiring,
            subscribed,
            refusing,
            stop,
            carrier: Some(carrier),
        }
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = self.carrier.take().unwrap().join();
    }
}

fn carry(node: usize, network: &Network, calls: &Receiver<(Call, Answer)>, ends: &BridgeEnds) {
    while let Ok((subscriber, topic)) = ends.subscribe_rx.try_recv() {
        subscriber.send_if_needed(&topic);
    }
    ends.held.release();
    while let Ok((hash, sent)) = ends.accepted_rx.try_recv() {
        sent.settle(Ok(delivery_info(&hash)));
    }
    let Ok((call, answer)) = calls.recv_timeout(Duration::from_millis(5)) else {
        return;
    };
    let is_down = network.store_is_down.load(Ordering::SeqCst);
    answer(match call {
        Call::Send(topic, payload) => succeeded(network.send(node, &topic, payload).into()),
        Call::RefusedSend => refused("no route"),
        Call::PeerId => succeeded(network.peer_id.lock().unwrap().clone().into()),
        Call::StoreNodes => succeeded(json!(r#"["/dns4/store/tcp/30303"]"#)),
        Call::StoreQuery(_) if is_down => refused("dial failed"),
        Call::StoreQuery(query) => succeeded(network.answer(&query)),
        Call::Other => succeeded(Value::Bool(true)),
    });
}

// ── The module ───────────────────────────────────────────────────────────────

/// What `init` and `shutdown` do with the accounts, on an instance directory
/// that outlives it.
struct Running(Link);

impl Running {
    fn start(dir: &Path, link: Link) -> Self {
        make_ready(dir, &link.wiring.key).unwrap();
        let home = Home::Primary(dir.to_owned());
        let chat_db = home.open_chat_db(&link.wiring.key).unwrap();
        add(start(&link.wiring, home, chat_db).unwrap());
        restore(&link.wiring);
        Self(link)
    }
}

impl std::ops::Deref for Running {
    type Target = Link;
    fn deref(&self) -> &Link {
        &self.0
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        end_all();
    }
}

/// Somebody else, whose module runs while the one under test may not.
struct Peer {
    account: Arc<ChatAccount>,
    _link: Link,
    _dir: TempDir,
}

impl Peer {
    fn address(&self) -> String {
        self.account.address.to_string()
    }

    fn convo_id(&self) -> String {
        wait_for("the peer's invite", || {
            self.account
                .with_display(|d| d.state.chats.keys().next().cloned())
        })
    }

    fn send(&self, convo_id: &str, text: &str) {
        self.account
            .with_client(|client| client.send_message(convo_id, text.as_bytes()).map(drop))
            .unwrap()
            .unwrap();
    }

    fn holds(&self, convo_id: &str) -> bool {
        self.account
            .with_display(|d| d.state.chats.contains_key(convo_id))
    }

    /// The texts others wrote, as they came.
    fn heard(&self, convo_id: &str) -> Vec<String> {
        self.account.with_display(|d| {
            let messages = &d.state.chats[convo_id].messages;
            let theirs = messages.iter().filter(|m| !m.from_self);
            theirs.map(|m| m.content.clone()).collect()
        })
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        abandon(&self.account);
    }
}

/// An instance directory and a registry, for one test's turn.
struct Instance {
    dir: TempDir,
    registry: Registry,
    registry_url: String,
    network: Network,
    _turn: MutexGuard<'static, ()>,
}

impl Instance {
    fn new() -> Self {
        let turn = TURN.lock().unwrap_or_else(|e| e.into_inner());
        logged();
        events();
        let registry = Registry::default();
        Self {
            dir: tempfile::tempdir().unwrap(),
            registry_url: registry.serve(),
            registry,
            network: Network::default(),
            _turn: turn,
        }
    }

    fn start(&self) -> Running {
        let dir = self.dir.path();
        Running::start(dir, Link::new(dir, &self.registry_url, &self.network))
    }

    fn peer(&self) -> Peer {
        let dir = tempfile::tempdir().unwrap();
        let link = Link::new(dir.path(), &self.registry_url, &self.network);
        let home = Home::Primary(dir.path().to_owned());
        let chat_db = home.open_chat_db(&link.wiring.key).unwrap();
        Peer {
            account: start(&link.wiring, home, chat_db).unwrap(),
            _link: link,
            _dir: dir,
        }
    }

    /// Every file and directory there is, by path.
    fn files(&self) -> BTreeSet<PathBuf> {
        fn walk(dir: &Path, found: &mut BTreeSet<PathBuf>) {
            for entry in fs::read_dir(dir).unwrap().flatten() {
                found.insert(entry.path());
                if entry.path().is_dir() {
                    walk(&entry.path(), found);
                }
            }
        }
        let mut found = BTreeSet::new();
        walk(self.dir.path(), &mut found);
        found
    }

    fn account_dir(&self, address: &str) -> PathBuf {
        self.dir.path().join("accounts").join(address)
    }
}

/// What every thread of the process logs, past the filter `init` installs.
fn logged() -> &'static Arc<Mutex<Vec<u8>>> {
    static LOGGED: OnceLock<Arc<Mutex<Vec<u8>>>> = OnceLock::new();

    #[derive(Clone)]
    struct Sink(Arc<Mutex<Vec<u8>>>);
    impl Write for Sink {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    impl<'a> MakeWriter<'a> for Sink {
        type Writer = Self;
        fn make_writer(&'a self) -> Self {
            self.clone()
        }
    }

    LOGGED.get_or_init(|| {
        let written = Arc::new(Mutex::new(Vec::new()));
        let to_sink = tracing_subscriber::fmt::layer()
            .with_writer(Sink(written.clone()))
            .with_ansi(false);
        let subscriber = tracing_subscriber::registry()
            .with(to_sink)
            .with(crate::privacy::KeepTemporaryOut);
        tracing::subscriber::set_global_default(subscriber).unwrap();
        written
    })
}

/// Every event the module raised, as its name and arguments.
fn events() -> &'static Mutex<Vec<(String, Value)>> {
    static EVENTS: Mutex<Vec<(String, Value)>> = Mutex::new(Vec::new());
    extern "C" fn record(name: *const c_char, args: *const c_char, _: *mut c_void) {
        // SAFETY: the scaffold passes two C strings that live for the call.
        let (name, args) = unsafe { (CStr::from_ptr(name), CStr::from_ptr(args)) };
        EVENTS.lock().unwrap().push((
            name.to_str().unwrap().to_owned(),
            serde_json::from_slice(args.to_bytes()).unwrap(),
        ));
    }
    crate::logos_module_set_emit_callback(Some(record), std::ptr::null_mut());
    &EVENTS
}

fn raised(name: &str, first_arg: &str) -> bool {
    events()
        .lock()
        .unwrap()
        .iter()
        .any(|(raised, args)| raised == name && args[0] == first_arg)
}

fn primary() -> InUse {
    find(None).unwrap()
}

fn wait_for<T>(what: &str, mut look: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Some(found) = look() {
            return found;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(20));
    }
}

fn conversation_of(account: &str) -> Option<Conversation> {
    list_conversations()
        .into_iter()
        .find(|c| c.account == account)
}

fn messages(handle: &str) -> Vec<Message> {
    get_messages(&handle.to_owned().into())
}

fn send(handle: &str, content: &str) {
    send_message(&handle.to_owned().into(), content).unwrap();
}

/// Opens a conversation from `from` to `to`, both here, and has each write to the
/// other. Returns the handle each has for it.
fn talk(from: &str, to: &str) -> (String, String) {
    let theirs = create_conversation(&find_named(from).unwrap(), to).unwrap();
    let ours = wait_for("the invite", || conversation_of(to)).convo_id;
    for (writer, reader, text) in [(&theirs, &ours, "ahoy"), (&ours, &theirs, "hi there")] {
        send(writer, text);
        wait_for(text, || {
            messages(reader)
                .into_iter()
                .find(|m| m.content == text && !m.from_self)
        });
    }
    (theirs, ours)
}

fn addresses() -> Vec<String> {
    list().into_iter().map(|a| a.address).collect()
}

// ── Tests ────────────────────────────────────────────────────────────────────

const ID: &str = "3f2a";

fn address() -> AccountAddr {
    AccountAddr::from(&Ed25519SigningKey::generate().verifying_key())
}

#[test]
fn a_handle_reads_back_as_written() {
    let saro = address();
    for (handle, written) in [
        (
            ConvoHandle {
                account: None,
                convo_id: ID.into(),
            },
            ID.to_owned(),
        ),
        (
            ConvoHandle {
                account: Some(saro.clone()),
                convo_id: ID.into(),
            },
            format!("{saro}.{ID}"),
        ),
    ] {
        assert_eq!(handle.to_string(), written);
        assert_eq!(ConvoHandle::from(written), handle);
    }
}

/// An id callers made up is some conversation the primary account doesn't have.
#[test]
fn a_handle_that_names_no_account_is_the_primarys() {
    for unusual in [
        "",
        ".",
        "saro.3f2a",
        ".3f2a",
        &format!("{}.", "zz".repeat(32)),
    ] {
        assert_eq!(
            ConvoHandle::from(unusual.to_owned()),
            ConvoHandle {
                account: None,
                convo_id: unusual.into(),
            }
        );
    }
}

#[test]
fn two_accounts_hold_one_conversation_apart() {
    let instance = Instance::new();
    let running = instance.start();
    let saro = actions::get_address();
    let raya = create(&running.wiring, "Raya", false).unwrap();

    let (saros, rayas) = talk(&saro, &raya);

    // Both are libchat's one id, and only the primary's stands alone.
    assert_eq!(rayas, format!("{raya}.{saros}"));
    assert_eq!(list_conversations().len(), 2);
    let read = |handle: &str| {
        messages(handle)
            .into_iter()
            .map(|m| (m.from_self, m.content, m.sender))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        read(&saros),
        [
            (true, "ahoy".to_owned(), None),
            (false, "hi there".to_owned(), Some(raya.clone())),
        ]
    );
    assert_eq!(
        read(&rayas),
        [
            (false, "ahoy".to_owned(), Some(saro.clone())),
            (true, "hi there".to_owned(), None),
        ]
    );
    // Events name the conversation as the calls do.
    for (event, handle) in [
        ("conversation_created", &saros),
        ("conversation_created", &rayas),
        ("message_sent", &rayas),
        ("message_received", &rayas),
        ("message_received", &saros),
    ] {
        assert!(raised(event, handle), "{event} for {handle}");
    }

    // What one does to it leaves the other's alone.
    set_conversation_nickname(&rayas.clone().into(), "me").unwrap();
    assert_eq!(conversation_of(&saro).unwrap().nickname, None);
    delete_conversation(&rayas.into()).unwrap();
    assert_eq!(conversation_of(&raya).map(|c| c.convo_id), None);
    assert_eq!(messages(&saros).len(), 2);
}

#[test]
fn typed_messages_go_between_a_kept_and_a_temporary_account() {
    let instance = Instance::new();
    let running = instance.start();
    let raya = create(&running.wiring, "", false).unwrap();
    let pax = create(&running.wiring, "", true).unwrap();
    let (rayas, paxs) = talk(&raya, &pax);

    for (from, to) in [(&rayas, &paxs), (&paxs, &rayas)] {
        let image = TypedContent {
            content_type: "image/webp".into(),
            payload_base64: "/wA=".into(),
            fallback: None,
            in_reply_to: None,
        };
        let id = send_typed_message(&from.clone().into(), image).unwrap();

        let received = wait_for("the image", || {
            let typed = get_typed_messages(&to.clone().into(), 0);
            typed.into_iter().find(|m| !m.from_self)
        });
        assert_eq!(received.message_id, Some(id));
        assert_eq!(received.payload_base64, "/wA=");
        assert!(raised("typed_message_received", to));
    }
}

#[test]
fn a_failed_send_is_reported_to_the_account_that_sent_it() {
    let instance = Instance::new();
    let running = instance.start();
    let saro = actions::get_address();
    let raya = create(&running.wiring, "", false).unwrap();
    let (saros, rayas) = talk(&saro, &raya);

    running.refusing.store(true, Ordering::SeqCst);
    send(&rayas, "lost");

    wait_for("the failure", || {
        raised("message_failed", &rayas).then_some(())
    });
    assert!(!raised("message_failed", &saros));
}

fn logos() -> crate::network::Network {
    crate::network::Network::Preset("logos.dev".into())
}

/// Leaves the anonymity level as other tests expect it.
struct Reset;

impl Drop for Reset {
    fn drop(&mut self) {
        anonymity::ask(None, &logos());
    }
}

#[test]
fn what_goes_out_in_parts_arrives_whole() {
    let instance = Instance::new();
    let running = instance.start();
    let saro = actions::get_address();
    let raya = create(&running.wiring, "", true).unwrap();
    let _reset = Reset;
    *instance.network.peer_id.lock().unwrap() = PEER_ID.into();
    anonymity::ask(Some(Anonymity::Required), &logos());
    anonymity::node_runs_at(Some(Anonymity::Required), false, Some(PEER_ID.into())).unwrap();

    let (saros, rayas) = talk(&saro, &raya);
    let large = "x".repeat(3 * mix_parts::MAX_MESSAGE);
    send(&saros, &large);

    wait_for("the large message", || {
        messages(&rayas).into_iter().find(|m| m.content == large)
    });
}

#[test]
fn nothing_leaves_through_another_node_than_the_one_known_to_mix() {
    let instance = Instance::new();
    let _running = instance.start();
    let _reset = Reset;
    let raya = instance.peer();
    *instance.network.peer_id.lock().unwrap() = PEER_ID.into();
    anonymity::ask(Some(Anonymity::Required), &logos());
    anonymity::node_runs_at(Some(Anonymity::Required), false, Some(PEER_ID.into())).unwrap();
    let convo = meet(&raya);
    let sent = instance.network.stored.lock().unwrap().len();

    *instance.network.peer_id.lock().unwrap() = "16Uiu2b".into();
    send(&convo, "hidden?");

    wait_for("the failure", || {
        raised("message_failed", &convo).then_some(())
    });
    assert_eq!(instance.network.stored.lock().unwrap().len(), sent);
    let refused = send_message(&convo.into(), "hidden?").unwrap_err();
    assert!(refused.to_string().contains("unknown"), "{refused}");
}

#[test]
fn an_account_has_its_own_name() {
    let instance = Instance::new();
    let running = instance.start();
    set_display_name(&primary(), "Saro").unwrap();
    let raya = create(&running.wiring, "Raya", false).unwrap();

    set_display_name(&find_named(&raya).unwrap(), "Raya at work").unwrap();

    assert!(raised("display_name_changed", &raya));
    let listed: Vec<_> = list()
        .into_iter()
        .map(|a| (a.address, a.display_name, a.primary, a.temporary, a.error))
        .collect();
    let saro = actions::get_address();
    assert_eq!(
        listed,
        [
            (saro, "Saro".to_owned(), true, false, None),
            (raya, "Raya at work".to_owned(), false, false, None),
        ]
    );
}

#[test]
fn a_kept_account_comes_back_and_a_temporary_one_does_not() {
    let instance = Instance::new();
    let (saro, raya, rayas) = {
        let running = instance.start();
        let saro = actions::get_address();
        let raya = create(&running.wiring, "Raya", false).unwrap();
        create(&running.wiring, "", true).unwrap();
        let (_, rayas) = talk(&saro, &raya);
        (saro, raya, rayas)
    };
    assert!(list().is_empty(), "shutdown ends every account");

    let _running = instance.start();

    assert_eq!(addresses(), [saro, raya.clone()]);
    assert_eq!(list()[1].display_name, "Raya");
    let conversation = conversation_of(&raya).unwrap();
    assert_eq!(conversation.convo_id, rayas);
    assert!(!conversation.history_only);
    assert_eq!(messages(&rayas).len(), 2);
    send(&rayas, "back again");
}

/// Writes to `peer` in a new direct conversation and hears back. Returns the
/// conversation, whose handle is the peer's id for it too.
fn meet(peer: &Peer) -> String {
    let convo = create_conversation(&primary(), &peer.address()).unwrap();
    assert_eq!(peer.convo_id(), convo);
    send(&convo, "ahoy");
    wait_for("ahoy", || (peer.heard(&convo) == ["ahoy"]).then_some(()));
    peer.send(&convo, "hi there");
    wait_for("hi there", || (heard(&convo).len() == 1).then_some(()));
    convo
}

/// The texts others wrote, as `get_messages` lists them.
fn heard(convo: &str) -> Vec<String> {
    let theirs = messages(convo).into_iter().filter(|m| !m.from_self);
    theirs.map(|m| m.content).collect()
}

#[test]
fn a_restart_brings_what_was_sent_meanwhile_and_goes_on() {
    let instance = Instance::new();
    let raya = instance.peer();
    let convos = {
        let _running = instance.start();
        [meet(&raya), met_by(&raya)]
    };
    let missed = ["one", "two", "three", "four", "five"];
    for text in missed {
        convos.iter().for_each(|convo| raya.send(convo, text));
    }
    thread::sleep(Duration::from_millis(50));
    let closed_until = crate::module::now_ms() as i64;

    let _running = instance.start();
    // Written once it runs, and still listed after what came before.
    convos.iter().for_each(|convo| raya.send(convo, "six"));

    assert!(list_conversations().iter().all(|c| !c.history_only));
    for convo in &convos {
        wait_for("the missed messages", || {
            (heard(convo).len() == 7).then_some(())
        });
        assert_eq!(
            heard(convo),
            ["hi there", "one", "two", "three", "four", "five", "six"]
        );
        for message in messages(convo) {
            let is_missed = missed.contains(&message.content.as_str());
            assert!(!is_missed || message.timestamp_ms <= closed_until);
        }
        send(convo, "got them");
        wait_for("the answer", || {
            (raya.heard(convo) == ["ahoy", "got them"]).then_some(())
        });
    }
}

#[test]
fn a_conversation_started_meanwhile_is_there_with_its_messages() {
    let instance = Instance::new();
    let raya = instance.peer();
    let saro = {
        let _running = instance.start();
        actions::get_address()
    };
    let convo = create_conversation(&raya.account, &saro).unwrap();
    raya.send(&convo, "are you there?");
    thread::sleep(Duration::from_millis(50));

    let _running = instance.start();

    wait_for("the message", || {
        (heard(&convo) == ["are you there?"]).then_some(())
    });
    assert_eq!(list_conversations()[0].peer, Some(raya.address()));
}

#[test]
fn what_store_did_not_answer_for_is_asked_for_at_the_next_start() {
    let instance = Instance::new();
    let raya = instance.peer();
    // A DirectV2 conversation holds a message back while an earlier one is missing.
    let convo = {
        let _running = instance.start();
        met_by(&raya)
    };
    raya.send(&convo, "one");
    thread::sleep(Duration::from_millis(50));
    instance.network.store_is_down.store(true, Ordering::SeqCst);
    {
        let _running = instance.start();
        // No older message comes, so the live ones wait no longer.
        raya.send(&convo, "two");
        wait_for("the live message", || {
            (heard(&convo) == ["hi there", "two"]).then_some(())
        });
    }
    instance
        .network
        .store_is_down
        .store(false, Ordering::SeqCst);

    let _running = instance.start();

    wait_for("the missed message", || {
        (heard(&convo) == ["hi there", "two", "one"]).then_some(())
    });
}

/// One that the app ended before it was saved.
#[test]
fn a_conversation_missing_from_the_list_is_put_back() {
    let instance = Instance::new();
    let raya = instance.peer();
    let (convo, deleted) = {
        let _running = instance.start();
        let convo = meet(&raya);
        primary().with_display(|d| {
            let chat_db = d.chat_db.as_ref().unwrap();
            chat_db.execute("DELETE FROM chats", []).unwrap();
        });
        let deleted = create_conversation(&primary(), &raya.address()).unwrap();
        delete_conversation(&deleted.clone().into()).unwrap();
        (convo, deleted)
    };

    let _running = instance.start();

    let conversations = list_conversations();
    assert_eq!(conversations.len(), 1, "{deleted} stays deleted");
    assert_eq!(conversations[0].convo_id, convo);
    assert_eq!(conversations[0].kind, "direct");
    assert_eq!(conversations[0].peer, Some(raya.address()));
}

#[test]
fn a_kept_account_starts_without_the_registry() {
    let instance = Instance::new();
    let raya = instance.peer();
    let convo = {
        let _running = instance.start();
        set_display_name(&primary(), "Saro").unwrap();
        meet(&raya)
    };
    let address = raya.address();
    drop(raya);

    let link = Link::new(instance.dir.path(), "http://127.0.0.1:1", &instance.network);
    let _running = Running::start(instance.dir.path(), link);

    assert_eq!(list()[0].display_name, "Saro");
    assert_eq!(list_conversations()[0].peer, Some(address));
    send(&convo, "no one is there");
}

#[test]
fn a_temporary_account_leaves_no_file_and_no_line() {
    let instance = Instance::new();
    let running = instance.start();
    let before = instance.files();
    let logged_before = logged().lock().unwrap().len();
    let saro = create(&running.wiring, "Saro", true).unwrap();
    let raya = create(&running.wiring, "Raya", true).unwrap();

    let (saros, _) = talk(&saro, &raya);
    // While they are there, an account that is kept is still logged.
    actions::create_group_conversation(&primary(), "Book Club", "").unwrap();
    // What the core makes of a payload it cannot read, it logs.
    let inbox = find_named(&saro)
        .unwrap()
        .with_state(|state| state.publisher.inbox.clone())
        .unwrap();
    let topic = "/logos-chat/1/broken/proto";
    running
        .wiring
        .routes
        .join(topic, &inbox, || Ok::<_, ()>(()))
        .unwrap();
    running.wiring.routes.deliver(&MessageReceivedEvent {
        message_hash: "0xff".into(),
        content_topic: topic.into(),
        payload: vec![0xff; 8],
        source: "live".into(),
        timestamp: 0,
    });
    let received = messages(&saros).len();
    assert_eq!(received, 2);
    assert_eq!(instance.files(), before, "while they run");

    remove(&running.wiring, &saro).unwrap();
    remove(&running.wiring, &raya).unwrap();

    assert_eq!(instance.files(), before, "once they are gone");
    assert_eq!(addresses(), [actions::get_address()]);
    let log = String::from_utf8_lossy(&logged().lock().unwrap()[logged_before..]).into_owned();
    assert!(log.contains("created group conversation"));
    let convo_id = ConvoHandle::from(saros).convo_id;
    for said in [&saro[..8], &raya[..8], &convo_id, "handle_payload failed"] {
        assert!(!log.contains(said), "{said} was logged");
    }
}

#[test]
fn a_removed_account_is_erased() {
    let instance = Instance::new();
    let running = instance.start();
    let saro = actions::get_address();
    let before = running.subscribed.lock().unwrap().clone();
    let raya = create(&running.wiring, "Raya", false).unwrap();
    let (saros, rayas) = talk(&saro, &raya);
    assert!(instance.account_dir(&raya).join("chat.db").exists());

    remove(&running.wiring, &raya).unwrap();

    assert!(instance
        .files()
        .iter()
        .all(|file| !file.to_string_lossy().contains(&raya)));
    assert_eq!(addresses(), std::slice::from_ref(&saro));
    assert!(messages(&rayas).is_empty());
    assert!(matches!(
        send_message(&rayas.into(), "anyone?"),
        Err(CoreError::NoAccount)
    ));
    // The conversation's topic is the primary's too, so only its own inbox went.
    let after = running.subscribed.lock().unwrap().clone();
    assert!(after.is_superset(&before));
    assert_eq!(after.len(), before.len() + 1);
    send(&saros, "still here");

    assert!(matches!(
        remove(&running.wiring, &raya),
        Err(CoreError::NoAccount)
    ));
    assert!(matches!(
        remove(&running.wiring, &saro),
        Err(CoreError::PrimaryAccount)
    ));
    assert_eq!(addresses(), [saro]);
}

#[test]
fn an_erasure_cut_short_is_finished_at_the_next_start() {
    let instance = Instance::new();
    let raya = {
        let running = instance.start();
        create(&running.wiring, "", false).unwrap()
    };
    let dir = instance.account_dir(&raya);
    fs::rename(&dir, dir.with_file_name(format!("{ERASING}{raya}"))).unwrap();

    let _running = instance.start();

    assert_eq!(addresses(), [actions::get_address()]);
    assert_eq!(fs::read_dir(dir.parent().unwrap()).unwrap().count(), 0);
}

#[test]
fn an_account_that_fails_to_start_stops_no_other() {
    let instance = Instance::new();
    let (raya, pax, zoe) = {
        let running = instance.start();
        let make = || create(&running.wiring, "", false).unwrap();
        (make(), make(), make())
    };
    fs::write(instance.account_dir(&raya).join("chat.db"), "not one").unwrap();
    fs::remove_file(instance.account_dir(&pax).join("chat.db")).unwrap();

    let running = instance.start();

    let failed = |address: &str| {
        list()
            .into_iter()
            .find(|a| a.address == address)
            .unwrap()
            .error
    };
    assert!(failed(&raya).unwrap().contains("chat.db"));
    assert!(failed(&pax).unwrap().contains("key is missing"));
    assert_eq!(failed(&zoe), None);
    assert!(find_named(&zoe).is_ok());
    assert!(matches!(find_named(&raya), Err(CoreError::NoAccount)));

    remove(&running.wiring, &raya).unwrap();
    assert!(!instance.account_dir(&raya).exists());
    assert!(!addresses().contains(&raya));
}

#[test]
fn an_account_that_failed_to_start_is_tried_again() {
    let instance = Instance::new();
    let raya = {
        let running = instance.start();
        create(&running.wiring, "Raya", false).unwrap()
    };
    // Without an installation kept, it needs the registry.
    fs::remove_file(instance.account_dir(&raya).join("identity.db")).unwrap();
    instance.registry.refuse(&raya);
    let running = instance.start();
    assert!(list()[1].error.is_some());

    instance.registry.accept_all();
    restore(&running.wiring);

    let raya_now = &list()[1];
    assert_eq!((&raya_now.address, &raya_now.error), (&raya, &None));
    assert_eq!(raya_now.display_name, "Raya");
}

#[test]
fn an_account_that_cannot_be_made_leaves_nothing() {
    let instance = Instance::new();
    let running = instance.start();
    let subscribed = running.subscribed.lock().unwrap().clone();
    instance
        .registry
        .refused
        .lock()
        .unwrap()
        .insert("/v0/keypackage".into());

    for temporary in [false, true] {
        assert!(create(&running.wiring, "Raya", temporary).is_err());
        assert!(matches!(
            create(&running.wiring, "\n\u{202E}", temporary),
            Err(CoreError::DisplayName(_))
        ));
    }

    assert_eq!(addresses(), [actions::get_address()]);
    assert_eq!(
        fs::read_dir(instance.dir.path().join("accounts"))
            .unwrap()
            .count(),
        0
    );
    assert_eq!(*running.subscribed.lock().unwrap(), subscribed);
    assert!(crate::privacy::may_log_unattributed());
}

/// The profile the module made before it ran several accounts: one `chat.db`,
/// under a key derived from the directory.
#[test]
fn a_profile_from_before_opens_as_the_primary_account() {
    let instance = Instance::new();
    let seed = Ed25519SigningKey::generate().seed();
    {
        let path = instance.dir.path().to_str().unwrap();
        let key = format!("rust-chat-{}", path.replace('/', "_"));
        let chat_db = Path::new(&format!("{path}/chat.db")).to_owned();
        let chat_db = persistence::open(&chat_db, &key).unwrap();
        persistence::save_account_seed(&chat_db, &seed).unwrap();
        chat_db
            .execute(
                "INSERT INTO chats (chat_id, kind, nickname) VALUES (?1, 'direct', 'raya')",
                [ID],
            )
            .unwrap();
    }

    let running = instance.start();

    let saro = AccountAddr::from(&Ed25519SigningKey::from_seed(&seed).verifying_key());
    assert_eq!(actions::get_address(), saro.to_string());
    let conversations = list_conversations();
    assert_eq!(conversations.len(), 1);
    assert_eq!(conversations[0].convo_id, ID);
    assert_eq!(conversations[0].account, saro.to_string());
    assert_eq!(conversations[0].nickname.as_deref(), Some("raya"));
    assert!(primary().is_primary());

    // Nobody can make its key any more.
    drop(running);
    for db in [CHAT_DB, IDENTITY_DB] {
        let conn = Connection::open(instance.dir.path().join(db)).unwrap();
        let guess = store_key::guessable(instance.dir.path());
        conn.pragma_update(None, "key", guess).unwrap();
        let read = conn.query_row("SELECT count(*) FROM sqlite_master", [], |_| Ok(()));
        assert!(read.is_err(), "{db}");
    }
}

#[test]
fn a_busy_account_holds_up_no_other_and_no_read() {
    let instance = Instance::new();
    let running = instance.start();
    let saro = actions::get_address();
    let raya = create(&running.wiring, "", false).unwrap();
    let pax = create(&running.wiring, "", false).unwrap();
    let (saros, _) = talk(&saro, &raya);

    primary()
        .with_client(|_| {
            // On another thread, as a second caller is.
            let (done_tx, done_rx) = crossbeam_channel::bounded(1);
            thread::spawn(move || {
                talk(&raya, &pax);
                let _ = done_tx.send((list().len(), messages(&saros).len()));
            });
            assert_eq!(done_rx.recv_timeout(TIMEOUT), Ok((3, 2)));
        })
        .unwrap();
}

/// Somebody whose app is the released one: the conversation they open is a
/// DirectV1, which every version reads.
fn met_by(peer: &Peer) -> String {
    let saro = actions::get_address();
    let convo = peer
        .account
        .with_client(|client| client.create_direct_conversation(&saro))
        .unwrap()
        .unwrap();
    peer.send(&convo, "hi there");
    wait_for("hi there", || (heard(&convo).len() == 1).then_some(()));
    send(&convo, "ahoy");
    wait_for("ahoy", || peer.holds(&convo).then_some(()));
    convo
}

/// The status of the message `text` that was sent to `convo`.
fn status(convo: &str, text: &str) -> String {
    let message = messages(convo).into_iter().find(|m| m.content == text);
    message.unwrap().status
}

fn wait_for_status(convo: &str, text: &str, expected: &str) {
    wait_for(&format!("{text} to be {expected}"), || {
        (status(convo, text) == expected).then_some(())
    });
}

fn statuses_raised(convo: &str, message_id: &str) -> Vec<String> {
    let events = events().lock().unwrap();
    let of_message = events.iter().filter(|(name, args)| {
        name == "message_status_changed" && args[0] == convo && args[1] == message_id
    });
    of_message
        .map(|(_, args)| args[2].as_str().unwrap().to_owned())
        .collect()
}

fn id_of(convo: &str, text: &str) -> String {
    let message = messages(convo).into_iter().find(|m| m.content == text);
    message.unwrap().message_id.unwrap()
}

#[test]
fn a_message_is_sent_and_then_delivered_once_the_peer_confirms_it() {
    let instance = Instance::new();
    let _running = instance.start();
    let raya = instance.peer();
    let protocol_of = |convo: &str| {
        let mut conversations = list_conversations().into_iter();
        conversations
            .find(|c| c.convo_id == convo)
            .unwrap()
            .protocol
    };
    let (with_phi, with_released) = (meet(&raya), met_by(&raya));
    assert_eq!(protocol_of(&with_phi).as_deref(), Some("DirectV2"));
    // To the one it invites, a DirectV1 conversation is a GroupV1.
    assert_eq!(protocol_of(&with_released).as_deref(), Some("GroupV1"));

    for convo in [with_phi, with_released] {
        send(&convo, "got this?");
        let id = id_of(&convo, "got this?");
        wait_for("got this?", || {
            (raya.heard(&convo).len() == 2).then_some(())
        });
        wait_for_status(&convo, "got this?", "sent");

        raya.send(&convo, "yes");

        wait_for_status(&convo, "got this?", "delivered");
        let messages = messages(&convo);
        let message = messages.iter().find(|m| m.content == "got this?").unwrap();
        assert!(message.delivered);
        assert_eq!(message.delivered_to, [raya.address()]);
        assert_eq!(statuses_raised(&convo, &id), ["sent", "delivered"]);
        assert!(messages.iter().all(|m| m.from_self || m.status.is_empty()));
    }
}

#[test]
fn a_failed_message_sent_again_arrives_once() {
    let instance = Instance::new();
    let running = instance.start();
    let raya = instance.peer();
    for convo in [meet(&raya), met_by(&raya)] {
        running.refusing.store(true, Ordering::SeqCst);
        send(&convo, "again");
        let id = id_of(&convo, "again");
        wait_for_status(&convo, "again", "failed");
        assert!(raised("message_failed", &convo));
        let handle = || convo.clone().into();
        // Still no way out.
        resend_message(&handle(), &id).unwrap();
        wait_for("the second failure", || {
            (statuses_raised(&convo, &id) == ["failed", "sending", "failed"]).then_some(())
        });

        running.refusing.store(false, Ordering::SeqCst);
        for _ in 0..2 {
            resend_message(&handle(), &id).unwrap();
            wait_for("the message to be out", || {
                ["sent", "delivered"]
                    .contains(&status(&convo, "again").as_str())
                    .then_some(())
            });
        }

        send(&convo, "after");
        wait_for("after", || {
            raya.heard(&convo)
                .contains(&"after".to_owned())
                .then_some(())
        });
        let heard = raya.heard(&convo);
        assert_eq!(heard.iter().filter(|text| *text == "again").count(), 1);
        assert!(resend_message(&handle(), "unknown").is_err());
    }
}

/// The emoji on the message `text`, each with whether it is this account's.
fn reactions(convo: &str, text: &str) -> Vec<(String, bool)> {
    let message = messages(convo).into_iter().find(|m| m.content == text);
    let reactions = message.unwrap().reactions.into_iter();
    reactions.map(|r| (r.emoji, r.from_self)).collect()
}

#[test]
fn replies_and_reactions_go_both_ways_and_outlive_a_restart() {
    const HEART: &str = "\u{2764}\u{FE0F}";
    const SMILE: &str = "\u{1F642}";
    let instance = Instance::new();
    let (saros, rayas) = {
        let running = instance.start();
        let saro = actions::get_address();
        let raya = create(&running.wiring, "", false).unwrap();
        let (saros, rayas) = talk(&saro, &raya);
        for (from, to, answered) in [(&saros, &rayas, "hi there"), (&rayas, &saros, "ahoy")] {
            let target = id_of(from, answered);
            let text = format!("re: {answered}");
            let id = send_reply(&from.clone().into(), &text, &target).unwrap();
            let reply = wait_for("the reply", || {
                messages(to).into_iter().find(|m| m.content == text)
            });
            assert_eq!(reply.message_id, Some(id));
            assert_eq!(reply.in_reply_to, Some(target));
        }

        let target = id_of(&saros, "ahoy");
        let react = |handle: &str, emoji: &str, on: bool| {
            set_reaction(&handle.to_owned().into(), &target, emoji, on).unwrap();
        };
        react(&rayas, HEART, true);
        react(&saros, SMILE, true);
        react(&saros, HEART, true);
        react(&saros, HEART, false);
        // Nothing to take back.
        react(&saros, "+1", false);
        for (handle, expected) in [
            (
                &saros,
                [(HEART.to_owned(), false), (SMILE.to_owned(), true)],
            ),
            (
                &rayas,
                [(HEART.to_owned(), true), (SMILE.to_owned(), false)],
            ),
        ] {
            wait_for("the reactions", || {
                (reactions(handle, "ahoy") == expected).then_some(())
            });
            assert!(raised("reactions_changed", handle));
            assert!(get_typed_messages(&handle.clone().into(), 0).is_empty());
            assert_eq!(messages(handle).len(), 4, "a reaction is no message");
        }
        assert!(set_reaction(&saros.clone().into(), "unknown", HEART, true).is_err());
        assert!(set_reaction(&saros.clone().into(), &target, "", true).is_err());
        (saros, rayas)
    };

    let _running = instance.start();

    assert_eq!(reactions(&saros, "ahoy").len(), 2);
    let reply = messages(&rayas).pop().unwrap();
    assert_eq!(reply.in_reply_to, Some(id_of(&rayas, "ahoy")));
}

// ── Edited, deleted, disappeared ─────────────────────────────────────────────

fn edit(convo: &str, message_id: &str, text: &str) -> Result<(), CoreError> {
    revision::edit(&convo.to_owned().into(), message_id, text)
}

fn delete(convo: &str, message_ids: &[&str]) -> Result<(), CoreError> {
    let ids: Vec<String> = message_ids.iter().map(|id| (*id).to_owned()).collect();
    revision::delete(&convo.to_owned().into(), &ids)
}

fn by_id(convo: &str, message_id: &str) -> Option<Message> {
    let mut messages = messages(convo).into_iter();
    messages.find(|m| m.message_id.as_deref() == Some(message_id))
}

/// The ids of `message_changed` in `convo`, as they came.
fn changes_raised(convo: &str) -> Vec<String> {
    let events = events_of("message_changed", convo).into_iter();
    events
        .map(|args| args[1].as_str().unwrap().to_owned())
        .collect()
}

fn image(of: &str) -> TypedContent {
    TypedContent {
        content_type: "image/webp".into(),
        payload_base64: STANDARD.encode(of),
        fallback: Some("sent an image".into()),
        in_reply_to: None,
    }
}

#[test]
fn an_edit_and_a_deletion_reach_everybody_and_outlive_a_restart() {
    let instance = Instance::new();
    let (saros, rayas, edited, deleted) = {
        let running = instance.start();
        let saro = actions::get_address();
        let raya = create(&running.wiring, "", false).unwrap();
        let (saros, rayas) = talk(&saro, &raya);
        let answered = id_of(&saros, "hi there");
        let as_saro = || ConvoHandle::from(saros.clone());
        let edited = send_reply(&as_saro(), "see you at nin", &answered).unwrap();
        let deleted = id_of(&saros, "ahoy");
        wait_for_status(&saros, "see you at nin", "sent");
        wait_for("the reply", || by_id(&rayas, &edited));
        set_reaction(&rayas.clone().into(), &deleted, "+1", true).unwrap();

        // Each of the two that are not the author is told no.
        let not_theirs = "the message cannot be changed: somebody else wrote it";
        assert_eq!(refusal(edit(&rayas, &edited, "ha")), not_theirs);
        assert_eq!(refusal(delete(&rayas, &[&edited])), not_theirs);

        edit(&saros, &edited, "see you at ten").unwrap();
        edit(&saros, &edited, "see you at nine").unwrap();
        // Nothing new.
        edit(&saros, &edited, "see you at nine").unwrap();
        delete(&saros, &[&deleted]).unwrap();

        wait_for("the deletion", || {
            by_id(&rayas, &deleted)?.deleted.then_some(())
        });
        for handle in [&saros, &rayas] {
            let now = by_id(handle, &edited).unwrap();
            assert_eq!(now.content, "see you at nine");
            assert_eq!(now.in_reply_to.as_ref(), Some(&answered));
            assert!(now.edited && !now.deleted);
            let gone = by_id(handle, &deleted).unwrap();
            assert_eq!((gone.content.as_str(), gone.edited), ("", false));
            assert!(gone.reactions.is_empty());
            assert_eq!(messages(handle).len(), 3, "neither is a message");
            assert!(get_typed_messages(&handle.clone().into(), 0).is_empty());
            let expected = [&edited, &edited, &deleted].map(Clone::clone);
            assert_eq!(changes_raised(handle), expected);
        }
        let gone = "the message cannot be changed: it is deleted";
        assert_eq!(refusal(edit(&saros, &deleted, "ahoy")), gone);
        assert!(set_reaction(&rayas.clone().into(), &deleted, "+1", true).is_err());
        delete(&saros, &[&deleted]).unwrap();
        (saros, rayas, edited, deleted)
    };

    let _running = instance.start();

    for handle in [&saros, &rayas] {
        assert_eq!(by_id(handle, &edited).unwrap().content, "see you at nine");
        assert!(by_id(handle, &deleted).unwrap().deleted);
    }
}

/// As an album is, whose first picture stands for it.
#[test]
fn messages_deleted_together_leave_one_behind() {
    let instance = Instance::new();
    let running = instance.start();
    let raya = create(&running.wiring, "", false).unwrap();
    let (saros, rayas) = talk(&actions::get_address(), &raya);
    let as_saro = ConvoHandle::from(saros.clone());
    // More than one deletion names.
    let ids: Vec<String> = (0..revision::MAX_ALSO + 3)
        .map(|n| send_typed_message(&as_saro, image(&n.to_string())).unwrap())
        .collect();
    let kept = send_typed_message(&as_saro, image("kept")).unwrap();
    let typed = |handle: &str| get_typed_messages(&handle.to_owned().into(), 0);
    wait_for("the pictures", || {
        (typed(&rayas).len() == ids.len() + 1).then_some(())
    });

    delete(&saros, &ids.iter().map(String::as_str).collect::<Vec<_>>()).unwrap();

    for handle in [&saros, &rayas] {
        wait_for("the deletion", || (typed(handle).len() == 2).then_some(()));
        let left = typed(handle);
        assert_eq!(left[0].message_id.as_ref(), Some(&ids[0]));
        assert!(left[0].deleted && left[0].payload_base64.is_empty());
        assert_eq!(left[0].content_type, "image/webp");
        assert_eq!(left[0].fallback, None);
        assert_eq!(left[1].message_id.as_ref(), Some(&kept));
        assert!(!left[1].deleted);
        assert_eq!(changes_raised(handle), ids);
    }
}

#[test]
fn an_edit_that_went_nowhere_is_sent_again() {
    let instance = Instance::new();
    let running = instance.start();
    let raya = instance.peer();
    let convo = meet(&raya);
    let id = id_of(&convo, "ahoy");
    wait_for_status(&convo, "ahoy", "delivered");
    running.refusing.store(true, Ordering::SeqCst);

    edit(&convo, &id, "ahoy!").unwrap();

    wait_for_status(&convo, "ahoy!", "failed");
    assert!(events_of("message_failed", &convo)
        .iter()
        .any(|args| args[1] == id));
    assert_eq!(raya.heard(&convo), ["ahoy"]);

    running.refusing.store(false, Ordering::SeqCst);
    resend_message(&convo.clone().into(), &id).unwrap();

    wait_for("the edit", || {
        (raya.heard(&convo) == ["ahoy!"]).then_some(())
    });
    raya.send(&convo, "oh, ahoy!");
    wait_for_status(&convo, "ahoy!", "delivered");
    let refused = refusal(resend_message(&convo.clone().into(), &id));
    assert!(refused.contains("has arrived"), "{refused}");

    running.refusing.store(true, Ordering::SeqCst);
    send(&convo, "lost");
    let lost = id_of(&convo, "lost");
    wait_for_status(&convo, "lost", "failed");
    assert!(refusal(edit(&convo, &lost, "found")).contains("was not sent"));
}

fn set_disappearing(convo: &str, seconds: i64) {
    timer::choose(&convo.to_owned().into(), seconds).unwrap();
}

fn mark_read(convo: &str, message_id: &str) {
    timer::start(&convo.to_owned().into(), &[message_id.to_owned()]).unwrap();
}

#[test]
fn messages_disappear_on_both_sides_once_they_were_read() {
    let instance = Instance::new();
    let (saros, rayas, unread) = {
        let running = instance.start();
        let raya = create(&running.wiring, "", false).unwrap();
        let (saros, rayas) = talk(&actions::get_address(), &raya);
        let choice = |handle: &str| conversation(handle).unwrap().disappear_after_s;
        assert_eq!(choice(&saros), 0);

        set_disappearing(&saros, 2);

        wait_for("the choice", || (choice(&rayas) == 2).then_some(()));
        assert!(raised("conversation_updated", &rayas));
        for handle in [&saros, &rayas] {
            let told = get_typed_messages(&handle.clone().into(), 0);
            assert_eq!(told.len(), 1, "who chose it is told once");
            assert_eq!(told[0].disappear_after_s, 0);
        }

        send(&saros, "psst");
        let id = id_of(&saros, "psst");
        send_typed_message(&saros.clone().into(), image("secret")).unwrap();
        let received = wait_for("psst", || by_id(&rayas, &id));
        assert_eq!(received.content, "psst");
        assert_eq!(
            (received.disappear_after_s, received.disappears_at_ms),
            (2, None)
        );
        wait_for("one's own to go", || {
            by_id(&saros, &id).is_none().then_some(())
        });
        wait_for("one's own picture to go", || {
            (get_typed_messages(&saros.clone().into(), 0).len() == 1).then_some(())
        });
        assert!(raised("messages_disappeared", &saros));
        assert!(!raised("messages_disappeared", &rayas));
        assert!(by_id(&rayas, &id).is_some(), "nobody read it there");

        mark_read(&rayas, &id);
        assert!(by_id(&rayas, &id).unwrap().disappears_at_ms.is_some());
        wait_for("it to go", || by_id(&rayas, &id).is_none().then_some(()));
        assert!(raised("messages_disappeared", &rayas));
        // What was there before stays, and so does what comes once it is off again.
        assert_eq!(messages(&rayas).len(), 2);

        send(&saros, "read and left");
        let unread = id_of(&saros, "read and left");
        wait_for("the last one", || by_id(&rayas, &unread));
        set_disappearing(&rayas, 0);
        wait_for("the second choice", || (choice(&saros) == 0).then_some(()));
        send(&saros, "to stay");
        assert_eq!(
            by_id(&saros, &id_of(&saros, "to stay"))
                .unwrap()
                .disappear_after_s,
            0
        );
        mark_read(&rayas, &unread);
        (saros, rayas, unread)
    };
    thread::sleep(Duration::from_secs(2));

    let _running = instance.start();

    assert!(
        by_id(&rayas, &unread).is_none(),
        "its time was up meanwhile"
    );
    assert_eq!(conversation(&saros).unwrap().disappear_after_s, 0);
    assert_eq!(conversation(&rayas).unwrap().message_count, 3);
}

/// Somebody who wasn't there learns it with the first message.
#[test]
fn whoever_joins_later_learns_how_long_messages_stay() {
    let instance = Instance::new();
    let running = instance.start();
    let raya = create(&running.wiring, "", false).unwrap();
    let (saros, _) = talk(&actions::get_address(), &raya);
    set_disappearing(&saros, 3_600);
    let pax = create(&running.wiring, "", false).unwrap();
    let group = group_of("sailing", &[&raya]);
    set_disappearing(&group, 60);
    group::add_members(&group.clone().into(), &[&pax]).unwrap();
    let paxs = wait_for("the invite", || conversation_of(&pax)).convo_id;
    assert_eq!(conversation(&paxs).unwrap().disappear_after_s, 0);

    hear_each_other(&group, &paxs, "welcome");

    assert_eq!(conversation(&paxs).unwrap().disappear_after_s, 60);
}

// ── Running a group ──────────────────────────────────────────────────────────

fn conversation(handle: &str) -> Option<Conversation> {
    list_conversations()
        .into_iter()
        .find(|c| c.convo_id == handle)
}

/// The addresses in a group with their roles, those invited and not yet in apart.
fn roster(handle: &str) -> Vec<(String, String)> {
    let members = list_group_members(&handle.to_owned().into());
    let members = members.into_iter().filter(|m| !m.pending);
    let mut roster: Vec<_> = members.map(|m| (m.address, m.role)).collect();
    roster.sort();
    roster
}

fn roles(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut expected: Vec<_> = expected
        .iter()
        .map(|(address, role)| (address.to_string(), role.to_string()))
        .collect();
    expected.sort();
    expected
}

fn wait_for_roster(handle: &str, expected: &[(&str, &str)]) {
    let expected = roles(expected);
    wait_for("the roster", || (roster(handle) == expected).then_some(()));
}

/// The events of this name for the conversation, each without its name.
fn events_of(name: &str, handle: &str) -> Vec<Value> {
    let events = events().lock().unwrap();
    let those = events
        .iter()
        .filter(|(n, args)| n == name && args[0] == handle);
    those.map(|(_, args)| args.clone()).collect()
}

fn refusal(outcome: Result<(), CoreError>) -> String {
    outcome.unwrap_err().to_string()
}

/// A group that the primary account makes, with the accounts at `guests` in it.
fn group_of(name: &str, guests: &[&str]) -> String {
    let convo = create_group_conversation(&primary(), name, "").unwrap();
    group::add_members(&convo.clone().into(), guests).unwrap();
    for guest in guests {
        wait_for("the guest", || conversation(&format!("{guest}.{convo}")));
    }
    wait_for("the whole roster", || {
        (roster(&convo).len() == guests.len() + 1).then_some(())
    });
    convo
}

/// Both hear each other in the conversation, `one` first.
fn hear_each_other(one: &str, other: &str, text: &str) {
    for (from, to) in [(one, other), (other, one)] {
        let text = format!("{text} from {from}");
        send(from, &text);
        wait_for(&text, || heard(to).contains(&text).then_some(()));
    }
}

#[test]
fn an_admin_runs_a_group() {
    let instance = Instance::new();
    let running = instance.start();
    let saro = actions::get_address();
    let raya = create(&running.wiring, "", false).unwrap();
    let pax = create(&running.wiring, "", false).unwrap();
    let convo = group_of("weekend", &[&raya, &pax]);
    let (rayas, paxs) = (format!("{raya}.{convo}"), format!("{pax}.{convo}"));

    let made = conversation(&convo).unwrap();
    assert_eq!(
        (&*made.own_role, &*made.invite_policy),
        ("admin", "everyone")
    );
    let joined = conversation(&rayas).unwrap();
    assert_eq!((&*joined.own_role, joined.left), ("member", false));
    wait_for_roster(
        &paxs,
        &[(&saro, "admin"), (&raya, "member"), (&pax, "member")],
    );

    // Who is no admin may change nothing.
    let not_an_admin = "only an admin of this group can do that";
    let as_raya = || ConvoHandle::from(rayas.clone());
    for refused in [
        group::set_metadata(&as_raya(), "mine", ""),
        group::set_role(&as_raya(), &raya, Role::Admin),
        group::set_invite_policy(&as_raya(), InvitePolicy::Admins),
        group::remove_members(&as_raya(), &[&pax]),
    ] {
        assert_eq!(refusal(refused), not_an_admin);
    }

    // What an admin asks for waits, and then everybody has it.
    let as_saro = || ConvoHandle::from(convo.clone());
    group::set_metadata(&as_saro(), "sailing", "on Sunday").unwrap();
    group::set_role(&as_saro(), &raya, Role::Admin).unwrap();
    group::set_invite_policy(&as_saro(), InvitePolicy::Admins).unwrap();
    let waiting = group::pending_changes(&as_saro());
    let waiting: Vec<_> = waiting
        .into_iter()
        .map(|c| (c.change, c.name, c.address, c.role, c.invite_policy))
        .collect();
    assert_eq!(
        waiting,
        [
            ("metadata".into(), Some("sailing".into()), None, None, None),
            (
                "role".into(),
                None,
                Some(raya.clone()),
                Some("admin".into()),
                None
            ),
            (
                "invite_policy".into(),
                None,
                None,
                None,
                Some("admins".into())
            ),
        ]
    );
    for handle in [&convo, &rayas, &paxs] {
        wait_for("the changes", || {
            let c = conversation(handle)?;
            let is_admin = *handle != paxs;
            (c.name.as_deref() == Some("sailing")
                && c.description.as_deref() == Some("on Sunday")
                && c.invite_policy == "admins"
                && c.own_role == if is_admin { "admin" } else { "member" })
            .then_some(())
        });
        assert!(raised("conversation_updated", handle));
    }
    wait_for("nothing to wait for", || {
        group::pending_changes(&as_saro()).is_empty().then_some(())
    });
    let mira = instance.peer();
    let as_pax = ConvoHandle::from(paxs.clone());
    assert_eq!(
        refusal(group::add_members(&as_pax, &[&mira.address()])),
        not_an_admin
    );

    // The admin she was made takes pax out, who keeps what he has.
    hear_each_other(&convo, &paxs, "before");
    group::remove_members(&as_raya(), &[&pax]).unwrap();
    wait_for("the end", || {
        let is_told = conversation(&paxs)?.own_role.is_empty();
        (is_told && actions::get_conversation_status(&as_pax) == "closed").then_some(())
    });
    for handle in [&convo, &rayas] {
        wait_for_roster(handle, &[(&saro, "admin"), (&raya, "admin")]);
        assert!(raised("members_changed", handle));
    }
    wait_for("the end to be recorded", || {
        raised("conversation_status_changed", &paxs).then_some(())
    });
    let over = conversation(&paxs).unwrap();
    assert_eq!(over.name.as_deref(), Some("sailing"));
    assert_eq!(
        (&*over.own_role, over.left, over.history_only),
        ("", false, false)
    );
    assert_eq!(messages(&paxs).len(), 2);
    let removed = "you were removed from this group";
    assert_eq!(refusal(send_message(&as_pax, "hello?")), removed);
    assert_eq!(refusal(group::leave(&as_pax)), removed);
    assert_eq!(refusal(group::set_metadata(&as_pax, "x", "")), removed);
    hear_each_other(&convo, &rayas, "after");
    assert_eq!(messages(&paxs).len(), 2);
}

/// Leaves, restarts, is invited back, and goes on with the history there. Then once
/// more with the conversation deleted in between.
#[test]
fn a_group_left_for_good_goes_on_after_an_invite_back() {
    let instance = Instance::new();
    let raya = instance.peer();
    let (raya_addr, back) = (raya.address(), |saro: &str| {
        // `add_members` finds accounts that run here, which the peer's isn't.
        let added = raya
            .account
            .with_client(|c| c.add_group_participants(&raya.convo_id(), &[saro]));
        added.unwrap().unwrap();
    });
    let (saro, convo) = {
        let _running = instance.start();
        let saro = actions::get_address();
        let convo = create_group_conversation(&raya.account, "weekend", "").unwrap();
        back(&saro);
        wait_for("the invite", || conversation(&convo));
        raya.send(&convo, "welcome");
        wait_for("the text", || (heard(&convo) == ["welcome"]).then_some(()));

        group::leave(&convo.clone().into()).unwrap();
        group::leave(&convo.clone().into()).unwrap();
        let left = conversation(&convo).unwrap();
        assert!(left.left);
        assert_eq!((&*left.own_role, &*left.invite_policy), ("", ""));
        assert_eq!(
            refusal(send_message(&convo.clone().into(), "one more")),
            "you left this group"
        );
        (saro, convo)
    };

    let running = instance.start();
    let handle = || ConvoHandle::from(convo.clone());
    let is_left = conversation(&convo).unwrap();
    assert!(is_left.left && !is_left.history_only);
    assert_eq!(actions::get_conversation_status(&handle()), "closed");
    assert_eq!(heard(&convo), ["welcome"]);
    let seats = || {
        raya.account
            .with_client(|c| c.participants(&convo).unwrap().len())
    };
    wait_for("raya to hear of it", || {
        (seats().unwrap() == 1).then_some(())
    });
    wait_for("only the inbox to be subscribed", || {
        (running.subscribed.lock().unwrap().len() == 1).then_some(())
    });

    back(&saro);
    wait_for("the way back", || {
        conversation(&convo).filter(|c| !c.left && c.own_role == "member")
    });
    wait_for("the event", || {
        raised("conversation_rejoined", &convo).then_some(())
    });
    wait_for("raya to have him", || (seats().unwrap() == 2).then_some(()));
    raya.send(&convo, "again");
    wait_for("the text", || {
        (heard(&convo) == ["welcome", "again"]).then_some(())
    });
    send(&convo, "I'm back");
    wait_for("the answer", || {
        (raya.heard(&convo) == ["I'm back"]).then_some(())
    });
    assert_eq!(
        roster(&convo),
        roles(&[(&saro, "member"), (&raya_addr, "admin")])
    );

    group::leave(&handle()).unwrap();
    delete_conversation(&handle()).unwrap();
    wait_for("raya to hear of it", || {
        (seats().unwrap() == 1).then_some(())
    });
    drop(running);
    let _running = instance.start();
    assert!(conversation(&convo).is_none(), "deleted for good");
    back(&saro);
    wait_for("a new conversation", || conversation(&convo));
    assert!(messages(&convo).is_empty());
}

#[test]
fn a_call_that_cannot_work_says_why() {
    let instance = Instance::new();
    let running = instance.start();
    let saro = actions::get_address();
    let raya = create(&running.wiring, "", false).unwrap();
    let pax = create(&running.wiring, "", false).unwrap();
    let convo = group_of("weekend", &[&raya]);
    let handle = || ConvoHandle::from(convo.clone());

    for (refused, why) in [
        (
            group::leave(&handle()),
            "the group needs another admin first",
        ),
        (
            group::set_role(&handle(), &saro, Role::Member),
            "the group needs another admin first",
        ),
        (
            group::set_role(&handle(), &pax, Role::Admin),
            "no one named is a member of this group",
        ),
        (
            group::remove_members(&handle(), &[&pax]),
            "no one named is a member of this group",
        ),
        (
            group::remove_members(&handle(), &[&saro]),
            "you can't remove yourself from a group; leave it instead",
        ),
        (
            group::leave(&"unknown".to_owned().into()),
            "conversation not found",
        ),
    ] {
        assert_eq!(refusal(refused), why);
    }

    // While one change waits, an invite or a removal can't be made.
    group::set_metadata(&handle(), "sailing", "").unwrap();
    for refused in [
        group::remove_members(&handle(), &[&raya]),
        group::add_members(&handle(), &[&pax]),
    ] {
        let why = refusal(refused);
        assert!(why.contains("another change"), "{why}");
    }

    let direct = create_conversation(&primary(), &raya).unwrap();
    let direct = || ConvoHandle::from(direct.clone());
    for refused in [
        group::leave(&direct()),
        group::set_metadata(&direct(), "x", ""),
        group::remove_members(&direct(), &[&raya]),
    ] {
        assert_eq!(refusal(refused), "this is not a group");
    }
    let listed = list_group_members(&direct());
    assert!(!listed.is_empty() && listed.iter().all(|m| m.role.is_empty()));
    assert!(group::parse_role("owner").is_err());
    assert!(group::parse_invite_policy("nobody").is_err());
}

/// Of two changes at once the group takes one, by chance. The library makes the other
/// again, so an invite gets there either way, and nothing is reported.
#[test]
fn an_invite_that_crosses_another_change_gets_there() {
    let instance = Instance::new();
    let running = instance.start();
    let raya = create(&running.wiring, "", false).unwrap();
    let convo = group_of("weekend", &[&raya]);
    let rayas = format!("{raya}.{convo}");
    let (as_saro, as_raya) = (
        ConvoHandle::from(convo.clone()),
        ConvoHandle::from(rayas.clone()),
    );

    for round in 0..4 {
        let guest = create(&running.wiring, "", true).unwrap();
        wait_for("raya to be free to invite", || {
            group::add_members(&as_raya, &[&guest]).ok()
        });
        group::set_metadata(&as_saro, &format!("round {round}"), "").unwrap();
        wait_for("the guest to be in", || {
            roster(&rayas)
                .iter()
                .any(|(member, _)| *member == guest)
                .then_some(())
        });
    }

    assert!(events_of("group_change_failed", &rayas).is_empty());
    hear_each_other(&convo, &rayas, "still here");
}

/// Since the invite was sent, the group lets only admins invite.
#[test]
fn an_invite_the_group_no_longer_allows_is_reported() {
    let instance = Instance::new();
    let running = instance.start();
    let raya = create(&running.wiring, "", false).unwrap();
    let convo = create_group_conversation(&primary(), "weekend", "").unwrap();

    group::record_invite_lost(&primary(), &convo, &[raya.parse().unwrap()]);

    let events = events_of("group_change_failed", &convo);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0][1], "invite");
    assert_eq!(events[0][2], json!(raya));
    assert!(events[0][3].as_str().unwrap().contains("only an admin"));
}

/// Somebody took the role away while the change waited.
#[test]
fn a_change_that_cannot_be_made_any_more_is_reported() {
    let instance = Instance::new();
    let running = instance.start();
    let raya = create(&running.wiring, "", false).unwrap();
    let convo = create_group_conversation(&primary(), "weekend", "").unwrap();
    let change = GroupChange::Role {
        account: raya.parse().unwrap(),
        role: Role::Admin,
    };

    group::record_change_failed(&primary(), &convo, &change, &ChangeFailure::NotAnAdmin);

    assert_eq!(
        events_of("group_change_failed", &convo),
        [json!([convo, "role", raya, "only an admin can do that"])]
    );
}

// ── Several computers, and a backup ──────────────────────────────────────────

const PASSPHRASE: &str = "correct horse battery";

fn backup_of(instance: &Instance, account: &str) -> PathBuf {
    static MADE: AtomicUsize = AtomicUsize::new(0);
    let name = format!("{}.backup", MADE.fetch_add(1, Ordering::SeqCst));
    let path = instance.dir.path().join(name);
    let dir = match &find_named(account).unwrap().home {
        Home::Kept(dir) => dir.ancestors().nth(2).unwrap().to_owned(),
        home => home.dir().unwrap().to_owned(),
    };
    save_backup(&StoreKey::in_file(&dir), account, &path, PASSPHRASE).unwrap();
    path
}

/// The account of `backup` on a second computer, which only these tests can look at:
/// the module under test is the first one.
fn second_computer(instance: &Instance, backup: &Path) -> Peer {
    let dir = tempfile::tempdir().unwrap();
    let link = Link::new(dir.path(), &instance.registry_url, &instance.network);
    let chat_db = dir.path().join(CHAT_DB);
    crate::backup::read(backup, "", PASSPHRASE, &chat_db, &link.wiring.key).unwrap();
    let home = Home::Primary(dir.path().to_owned());
    let chat_db = home.open_chat_db(&link.wiring.key).unwrap();
    Peer {
        account: start(&link.wiring, home, chat_db).unwrap(),
        _link: link,
        _dir: dir,
    }
}

impl Peer {
    fn devices(&self) -> Vec<crate::Device> {
        self.account.with_display(|d| d.devices.list())
    }

    fn is_in(&self, convo_id: &str) -> bool {
        self.account.with_display(|d| {
            let session = d.state.chats.get(convo_id);
            session.is_some_and(|session| !session.history_only)
        })
    }

    /// Every text of the conversation with whether the account wrote it.
    fn texts(&self, convo_id: &str) -> Vec<(bool, String)> {
        self.account.with_display(|d| {
            let messages = d.state.chats.get(convo_id).map(|s| &s.messages);
            let messages = messages.into_iter().flatten();
            messages.map(|m| (m.from_self, m.content.clone())).collect()
        })
    }
}

#[test]
fn a_restored_account_is_let_back_in_and_reads_its_history() {
    let instance = Instance::new();
    let raya = instance.peer();
    let _running = instance.start();
    let saro = actions::get_address();
    set_display_name(&primary(), "Saro").unwrap();
    let convo = meet(&raya);

    let laptop = second_computer(&instance, &backup_of(&instance, &saro));

    assert_eq!(laptop.address(), saro);
    assert_eq!(laptop.account.with_display(|d| d.own_name.clone()), "Saro");
    assert!(!laptop.is_in(&convo), "until somebody lets it in");
    let before = [(true, "ahoy".to_owned()), (false, "hi there".to_owned())];
    assert_eq!(laptop.texts(&convo), before);
    wait_for("the first computer to notice", || {
        raised("devices_changed", &saro).then_some(())
    });
    let here = devices::list(&saro);
    assert_eq!(here.len(), 2);
    assert!(here[0].own && !here[1].own);
    assert_eq!(laptop.devices()[1].id, here[1].id);
    assert!(laptop.devices()[1].own);
    wait_for("the invite back", || laptop.is_in(&convo).then_some(()));

    laptop.send(&convo, "from the laptop");
    wait_for("the peer to hear the laptop", || {
        raya.heard(&convo)
            .contains(&"from the laptop".into())
            .then_some(())
    });
    let own = wait_for("the message on the first computer", || {
        messages(&convo)
            .into_iter()
            .find(|m| m.content == "from the laptop")
    });
    assert!(own.from_self && own.sender.is_none());
    send(&convo, "from the desktop");
    raya.send(&convo, "I hear both");
    wait_for("both on the laptop", || {
        (laptop.texts(&convo).len() == 4).then_some(())
    });
    let after: BTreeSet<_> = laptop.texts(&convo).split_off(2).into_iter().collect();
    assert_eq!(
        after,
        BTreeSet::from([
            (true, "from the desktop".to_owned()),
            (false, "I hear both".to_owned())
        ])
    );
    // What one computer sent can be changed on the other, and goes in its time.
    edit(&convo, own.message_id.as_ref().unwrap(), "from my laptop").unwrap();
    wait_for("the edit", || {
        let text = "from my laptop".to_owned();
        (raya.texts(&convo).contains(&(false, text.clone()))).then_some(())
    });
    let timer = message_types::Timer {
        seconds: 1000,
        set_at: 0,
    };
    let going = crate::content::encode_text("going", None, Some(timer)).unwrap();
    let sent = laptop
        .account
        .with_client(|client| client.send_message(&convo, &going).map(drop));
    sent.unwrap().unwrap();
    wait_for("the message that goes", || {
        let mut messages = messages(&convo).into_iter();
        messages.find(|m| m.content == "going" && m.disappears_at_ms.is_some())
    });
    // One line for each person, whatever they run.
    let people = BTreeSet::from([saro.clone(), raya.address()]);
    let listed = list_group_members(&convo.clone().into());
    assert_eq!(listed.len(), 2);
    assert!(listed
        .iter()
        .all(|m| people.contains(&m.address) && !m.pending));
}

#[test]
fn a_conversation_started_on_one_computer_is_on_the_other() {
    let instance = Instance::new();
    let raya = instance.peer();
    let _running = instance.start();
    let laptop = second_computer(&instance, &backup_of(&instance, &actions::get_address()));
    wait_for("the first computer to notice", || {
        (devices::list(&actions::get_address()).len() == 2).then_some(())
    });

    let convo = create_conversation(&primary(), &raya.address()).unwrap();
    send(&convo, "ahoy");

    wait_for("the text on the other computer", || {
        (laptop.texts(&convo) == [(true, "ahoy".to_owned())]).then_some(())
    });
    let peer = laptop
        .account
        .with_display(|d| d.state.chats[&convo].peer.clone());
    assert_eq!(peer, Some(raya.address()), "not the account itself");
}

#[test]
fn a_computer_that_was_removed_stops_writing_until_it_is_brought_back() {
    let instance = Instance::new();
    let raya = instance.peer();
    let running = instance.start();
    let saro = actions::get_address();
    let convo = meet(&raya);
    let laptop = second_computer(&instance, &backup_of(&instance, &saro));
    wait_for("the invite back", || laptop.is_in(&convo).then_some(()));
    let here = devices::list(&saro)[0].id.clone();

    let own = devices::remove(&find_named(&saro).unwrap(), &here);
    assert!(refusal(own).contains("you are on"));
    let unknown = devices::remove(&find_named(&saro).unwrap(), "ab12");
    assert_eq!(refusal(unknown), "the account has no such installation");
    devices::remove(&laptop.account, &here).unwrap();

    wait_for("the news here", || list()[0].device_removed.then_some(()));
    assert!(devices::list(&saro).iter().all(|d| !d.own));
    let sent = send_message(&convo.clone().into(), "still here?");
    assert!(refusal(sent).contains("removed from the account"));
    assert!(create_conversation(&primary(), &raya.address()).is_err());
    assert_eq!(messages(&convo).len(), 2, "what was said can be read");

    instance.registry.refuse(&saro);
    assert!(rejoin(&running.wiring, &saro).is_err());
    assert_eq!(messages(&convo).len(), 2);
    assert!(list()[0].device_removed);
    instance.registry.refused.lock().unwrap().clear();
    rejoin(&running.wiring, &saro).unwrap();

    assert!(!list()[0].device_removed && list()[0].primary);
    assert_eq!(messages(&convo).len(), 2);
    assert_ne!(devices::list(&saro).last().unwrap().id, here);
    wait_for("the invite back here", || {
        conversation(&convo)
            .is_some_and(|c| !c.history_only)
            .then_some(())
    });
    send(&convo, "here again");
    wait_for("the peer to hear it", || {
        raya.heard(&convo)
            .contains(&"here again".into())
            .then_some(())
    });
}

#[test]
fn a_backup_takes_the_place_of_an_unused_account_only() {
    let instance = Instance::new();
    let raya = instance.peer();
    let backup = {
        let dir = instance.dir.path().join("lost");
        fs::create_dir_all(&dir).unwrap();
        let link = Link::new(&dir, &instance.registry_url, &instance.network);
        let _lost = Running::start(&dir, link);
        meet(&raya);
        backup_of(&instance, &actions::get_address())
    };

    let running = instance.start();
    let unused = actions::get_address();
    let restored = restore_backup(&running.wiring, &backup, PASSPHRASE).unwrap();

    assert_ne!(restored, unused);
    assert_eq!(addresses(), std::slice::from_ref(&restored));
    assert_eq!(actions::get_address(), restored);
    let conversations = list_conversations();
    assert_eq!(conversations.len(), 1);
    assert!(conversations[0].history_only);
    let refused = restore_backup(&running.wiring, &backup, PASSPHRASE);
    assert_eq!(
        refused.unwrap_err().to_string(),
        "the account runs here already"
    );
    drop(running);

    // After a restart it is the same one, and goes beside an account that is used.
    let running = instance.start();
    assert_eq!(addresses(), std::slice::from_ref(&restored));
    let raya_backup = {
        let path = instance.dir.path().join("raya.backup");
        let chat_db = raya
            .account
            .home
            .open_chat_db(&raya._link.wiring.key)
            .unwrap();
        crate::backup::write(&chat_db, "", &path, PASSPHRASE).unwrap();
        path
    };
    let raya_here = restore_backup(&running.wiring, &raya_backup, PASSPHRASE).unwrap();
    assert_eq!(raya_here, raya.address());
    assert_eq!(addresses(), [restored, raya_here.clone()]);
    assert!(instance.account_dir(&raya_here).join(CHAT_DB).exists());

    // Taken off the account again, so the other computer is alone.
    wait_for("both of Raya's", || {
        (raya.devices().len() == 2).then_some(())
    });
    remove(&running.wiring, &raya_here).unwrap();
    wait_for("only the other", || {
        (raya.devices().len() == 1).then_some(())
    });
    assert!(!raya.account.with_display(|d| d.devices.is_removed()));
}

#[test]
fn a_backup_that_cannot_be_used_changes_nothing() {
    let instance = Instance::new();
    let running = instance.start();
    let key = &running.wiring.key;
    let saro = actions::get_address();
    let temporary = create(&running.wiring, "", true).unwrap();
    let at = |name: &str| instance.dir.path().join(name);
    let refused = |outcome: Result<(), CoreError>, why: &str| {
        let refusal = refusal(outcome);
        assert!(refusal.contains(why), "{refusal}");
    };

    refused(
        save_backup(key, &saro, &at("a"), "too short"),
        "12 characters",
    );
    refused(
        save_backup(key, &saro, Path::new("a"), PASSPHRASE),
        "absolute path",
    );
    refused(
        save_backup(key, &saro, &at("none/a"), PASSPHRASE),
        "can't be written",
    );
    refused(
        save_backup(key, &temporary, &at("a"), PASSPHRASE),
        "temporary",
    );
    save_backup(key, &saro, &at("a"), PASSPHRASE).unwrap();
    refused(
        save_backup(key, &saro, &at("a"), PASSPHRASE),
        "exists already",
    );
    let bytes = fs::read(at("a")).unwrap();
    assert!(!bytes.starts_with(b"SQLite"), "encrypted");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(at("a")).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    let files = instance.files();
    let restore = |path: PathBuf, key: &str| restore_backup(&running.wiring, &path, key).map(drop);
    refused(
        restore(at("a"), "another passphrase"),
        "passphrase is wrong",
    );
    refused(restore(at("none"), PASSPHRASE), "can't be read");
    fs::write(at("b"), "a letter").unwrap();
    refused(restore(at("b"), PASSPHRASE), "not a backup");
    fs::remove_file(at("b")).unwrap();
    // One of somebody else, which the registry doesn't let in.
    let raya = instance.peer();
    let chat_db = raya
        .account
        .home
        .open_chat_db(&raya._link.wiring.key)
        .unwrap();
    crate::backup::write(&chat_db, "", &at("c"), PASSPHRASE).unwrap();
    instance.registry.refuse(&raya.address());
    assert!(restore(at("c"), PASSPHRASE).is_err());
    fs::remove_file(at("c")).unwrap();
    instance.registry.accept_all();
    crate::backup::write(&chat_db, "a-village", &at("d"), PASSPHRASE).unwrap();
    refused(restore(at("d"), PASSPHRASE), "from another network");
    fs::remove_file(at("d")).unwrap();

    assert_eq!(addresses(), [saro, temporary]);
    assert_eq!(instance.files(), files);
}

#[test]
fn an_account_whose_replacement_was_cut_short_is_still_there() {
    let instance = Instance::new();
    let saro = {
        let _running = instance.start();
        actions::get_address()
    };
    let dir = instance.dir.path();
    move_databases(dir, &dir.join(REPLACED)).unwrap();

    finish_replacing(dir).unwrap();
    let _running = instance.start();

    assert_eq!(actions::get_address(), saro);
    assert!(!dir.join(REPLACED).exists());
}
