//! Several accounts in one module, with real clients: over a node with no peers,
//! and a contact registry on a local port.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::ffi::{c_char, c_void, CStr};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tempfile::TempDir;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::SubscriberExt;

use super::*;
use crate::actions::{
    create_conversation, delete_conversation, get_messages, get_typed_messages, list_conversations,
    send_message, send_typed_message, set_conversation_nickname, set_display_name,
};
use crate::anonymity::{self, Anonymity};
use crate::delivery::{delivery_info, Answer};
use crate::mix_parts;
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

// ── A node ───────────────────────────────────────────────────────────────────

/// Accepts what it is sent, unless it is `refusing`. Like delivery_module's, it reports nothing of it
/// back, and no other node is there to hear it.
#[derive(Debug)]
struct LoneNode {
    subscribed: Arc<Mutex<BTreeSet<String>>>,
    refusing: Arc<AtomicBool>,
    calls: Sender<(Call, Answer)>,
}

#[derive(Debug)]
enum Call {
    Send,
    RefusedSend,
    Other,
}

impl Node for LoneNode {
    fn send(&self, _: &str, _: &[u8], answer: Answer) {
        let call = match self.refusing.load(Ordering::SeqCst) {
            true => Call::RefusedSend,
            false => Call::Send,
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
}

fn succeeded(value: Value) -> Result<Value, logos_rust_sdk::LogosError> {
    Ok(json!({ "success": true, "value": value, "error": null }))
}

/// The bridge's part and delivery_module's, until `stop`.
fn carry(calls: Receiver<(Call, Answer)>, ends: BridgeEnds, stop: Arc<AtomicBool>) {
    let mut sent = 0u32;
    while !stop.load(Ordering::SeqCst) {
        while let Ok((subscriber, topic)) = ends.subscribe_rx.try_recv() {
            subscriber.send_if_needed(&topic);
        }
        while let Ok((hash, sent)) = ends.accepted_rx.try_recv() {
            sent.settle(Ok(delivery_info(&hash)));
        }
        match calls.recv_timeout(Duration::from_millis(5)) {
            Ok((Call::Other, answer)) => answer(succeeded(Value::Bool(true))),
            Ok((Call::Send, answer)) => {
                sent += 1;
                answer(succeeded(Value::String(format!("0x{sent:08x}"))));
            }
            Ok((Call::RefusedSend, answer)) => {
                answer(Ok(json!({ "success": false, "error": "no route" })));
            }
            Err(_) => {}
        }
    }
}

// ── The module ───────────────────────────────────────────────────────────────

/// What `init` and `shutdown` do with the accounts, on an instance directory
/// that outlives it.
struct Running {
    wiring: Wiring,
    subscribed: Arc<Mutex<BTreeSet<String>>>,
    refusing: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    carrier: Option<JoinHandle<()>>,
}

impl Running {
    fn start(dir: &Path, registry_url: &str) -> Self {
        let (calls_tx, calls_rx) = crossbeam_channel::unbounded();
        let subscribed = Arc::new(Mutex::new(BTreeSet::new()));
        let refusing = Arc::new(AtomicBool::new(false));
        let node = Arc::new(LoneNode {
            subscribed: subscribed.clone(),
            refusing: refusing.clone(),
            calls: calls_tx,
        });
        let (wiring, ends) = Wiring::new(dir.to_owned(), registry_url.to_owned(), node);
        let stop = Arc::new(AtomicBool::new(false));
        let carrier = thread::spawn({
            let stop = stop.clone();
            move || carry(calls_rx, ends, stop)
        });

        let home = Home::Primary(dir.to_owned());
        let chat_db = home.open_chat_db().unwrap();
        add(start(&wiring, home, chat_db).unwrap());
        restore(&wiring);
        Self {
            wiring,
            subscribed,
            refusing,
            stop,
            carrier: Some(carrier),
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        end_all();
        self.stop.store(true, Ordering::SeqCst);
        let _ = self.carrier.take().unwrap().join();
    }
}

/// An instance directory and a registry, for one test's turn.
struct Instance {
    dir: TempDir,
    registry: Registry,
    registry_url: String,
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
            _turn: turn,
        }
    }

    fn start(&self) -> Running {
        Running::start(self.dir.path(), &self.registry_url)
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

#[test]
fn what_goes_out_in_parts_arrives_whole() {
    /// Leaves the level as other tests expect it.
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            anonymity::ask(None);
        }
    }
    let instance = Instance::new();
    let running = instance.start();
    let saro = actions::get_address();
    let raya = create(&running.wiring, "", true).unwrap();
    let _reset = Reset;
    anonymity::ask(Some(Anonymity::Required));
    anonymity::node_runs_at(Some(Anonymity::Required)).unwrap();

    let (saros, rayas) = talk(&saro, &raya);
    let large = "x".repeat(3 * mix_parts::MAX_MESSAGE);
    send(&saros, &large);

    wait_for("the large message", || {
        messages(&rayas).into_iter().find(|m| m.content == large)
    });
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
    assert!(conversation.history_only);
    assert_eq!(messages(&rayas).len(), 2);
}

#[test]
fn a_temporary_account_leaves_no_file_and_no_line() {
    let instance = Instance::new();
    let running = instance.start();
    let before = instance.files();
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
    let log = String::from_utf8_lossy(&logged().lock().unwrap()).into_owned();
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

    let _running = instance.start();

    let saro = AccountAddr::from(&Ed25519SigningKey::from_seed(&seed).verifying_key());
    assert_eq!(actions::get_address(), saro.to_string());
    let conversations = list_conversations();
    assert_eq!(conversations.len(), 1);
    assert_eq!(conversations[0].convo_id, ID);
    assert_eq!(conversations[0].account, saro.to_string());
    assert_eq!(conversations[0].nickname.as_deref(), Some("raya"));
    assert!(primary().is_primary());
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
