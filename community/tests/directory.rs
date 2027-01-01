//! The contact directory, over HTTP as the chat app uses it.

use std::io::Write;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use account_log::MAX_PAYLOAD_BYTES;
use phi_community_server::directory::Directory;
use phi_community_server::http;
use serde_json::{Value, json};
use tempfile::TempDir;

mod common;
use common::{Account, Device, answer, get, post, send};

const TOKEN: &str = "0123456789abcdef0123456789abcdef";

/// Serves the directory kept in `folder` for the rest of the process.
fn serve(folder: &Path) -> SocketAddr {
    let directory = Directory::open(folder, TOKEN).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = listener.local_addr().unwrap();
    thread::spawn(move || http::serve(listener, move |request| directory.answer(request)));
    at
}

fn with_token(path: &str) -> String {
    format!("/{TOKEN}{path}")
}

#[test]
fn an_account_can_only_grow() {
    let folder = TempDir::new().unwrap();
    let at = serve(folder.path());
    let account = Account::new();
    let path = with_token(&account.path());
    assert_eq!(get(at, &path).status, 404);

    let first = account.log(&["Raya"]);
    assert_eq!(post(at, &path, &first).status, 200);
    assert_eq!(get(at, &path).body, first);

    let second = account.log(&["Raya", "Raya S."]);
    assert_eq!(post(at, &path, &second).status, 200);
    assert_eq!(post(at, &path, &second).status, 200, "the same again");
    assert_eq!(get(at, &path).body, second);

    assert_eq!(post(at, &path, &first).status, 409, "an older one");
    let rewritten = account.log(&["Saro", "Raya S.", "Raya"]);
    assert_eq!(post(at, &path, &rewritten).status, 409);
    assert_eq!(get(at, &path).body, second);
}

#[test]
fn only_its_owner_publishes_an_account() {
    let folder = TempDir::new().unwrap();
    let at = serve(folder.path());
    let (account, stranger) = (Account::new(), Account::new());
    let path = with_token(&account.path());

    assert_eq!(post(at, &path, &stranger.log(&["Saro"])).status, 400);
    assert_eq!(get(at, &path).status, 404);

    let log = account.log(&["Raya"]);
    assert_eq!(post(at, &path, &log).status, 200);
    let forged = stranger.log(&["Raya", "Saro"]);
    assert_eq!(post(at, &path, &forged).status, 400);
    assert_eq!(post(at, &path, b"").status, 400);
    assert_eq!(post(at, &path, &[7; 200]).status, 400);
    assert_eq!(get(at, &path).body, log);
}

#[test]
fn a_newer_key_package_replaces_an_older_one() {
    let folder = TempDir::new().unwrap();
    let at = serve(folder.path());
    let device = Device::new();
    let publish = |key_package: &Value| {
        let body = key_package.to_string();
        post(at, &with_token("/v0/keypackage"), body.as_bytes()).status
    };
    let held =
        || -> Value { serde_json::from_slice(&get(at, &with_token(&device.path())).body).unwrap() };
    let without_id = |key_package: &Value| json!({"payload": key_package["payload"], "signature": key_package["signature"]});
    assert_eq!(get(at, &with_token(&device.path())).status, 404);

    // The second time is the larger number only as a number, not byte by byte.
    let older = device.key_package(255, b"older");
    let newer = device.key_package(256, b"newer");
    assert_eq!(publish(&older), 200);
    assert_eq!(held(), without_id(&older));
    assert_eq!(publish(&newer), 200);
    assert_eq!(publish(&newer), 200, "the same again");
    assert_eq!(publish(&older), 409);
    assert_eq!(held(), without_id(&newer));
    // An app that publishes two in a row can make both in one millisecond.
    let newer = device.key_package(256, b"in the same millisecond");
    assert_eq!(publish(&newer), 200);
    assert_eq!(held(), without_id(&newer));

    let mut forged = Device::new().key_package(257, b"forged");
    forged["device_id"] = device.id().into();
    assert_eq!(publish(&forged), 400);
    for (field, value) in [
        ("device_id", "../../network"),
        ("device_id", ""),
        ("payload", "not base64!"),
        ("payload", "AAAA"),
        ("signature", "AAAA"),
    ] {
        let mut broken = device.key_package(258, b"broken");
        broken[field] = value.into();
        assert_eq!(publish(&broken), 400, "{field}: {value}");
    }
    assert_eq!(publish(&json!({"device_id": device.id()})), 400);
    assert_eq!(held(), without_id(&newer));
}

#[test]
fn everything_else_is_not_found_and_says_nothing() {
    let folder = TempDir::new().unwrap();
    let at = serve(folder.path());
    let account = Account::new();
    let log = account.log(&["Raya"]);
    let path = account.path();
    assert_eq!(post(at, &with_token(&path), &log).status, 200);

    let address = path.rsplit('/').next().unwrap();
    let wrong_token = TOKEN.replace('f', "0");
    for path in [
        "/".to_owned(),
        "/v1".to_owned(),
        path.clone(),
        format!("/{path}"),
        format!("/{wrong_token}{path}"),
        format!("/{}{path}", &TOKEN[1..]),
        format!("/{TOKEN}"),
        with_token("/"),
        with_token("/v0/keypackage"),
        with_token(&format!("/v2/account/{address}")),
        with_token(&format!("/v1/account/{}", address.to_uppercase())),
        with_token(&format!("/v1/account/{address}/")),
        with_token(&format!("/v1/account/{address}.tmp")),
        with_token("/v1/account/../accounts"),
        with_token("/v1/account/%2e%2e"),
    ] {
        let answer = get(at, &path);
        assert_eq!((answer.status, answer.body), (404, vec![]), "{path}");
    }
    let newer = account.log(&["Raya", "Raya S."]);
    let refused = post(at, &format!("/{wrong_token}{path}"), &newer);
    assert_eq!((refused.status, refused.body), (404, vec![]));
    let delete = format!("DELETE {} HTTP/1.1\r\n\r\n", with_token(&path));
    assert_eq!(send(at, delete.as_bytes()).status, 404);
    assert_eq!(get(at, &with_token(&path)).body, log);
}

#[test]
fn a_request_has_a_limited_size() {
    let folder = TempDir::new().unwrap();
    let at = serve(folder.path());
    let path = with_token(&Account::new().path());

    let largest = vec![0; 64 + MAX_PAYLOAD_BYTES];
    assert_eq!(post(at, &path, &largest).status, 400, "read, and not a log");
    let too_large = vec![0; 64 + MAX_PAYLOAD_BYTES + 1];
    assert_eq!(post(at, &path, &too_large).status, 413);
    let claimed = format!(
        "POST {path} HTTP/1.1\r\nContent-Length: {}\r\n\r\n",
        u64::MAX
    );
    assert_eq!(send(at, claimed.as_bytes()).status, 413);
    // Its sender hears so although it is still sending.
    let key_package = with_token("/v0/keypackage");
    assert_eq!(post(at, &key_package, &vec![b' '; 8_000_000]).status, 413);
    let unmeasured = format!("POST {path} HTTP/1.1\r\n\r\n");
    assert_eq!(send(at, unmeasured.as_bytes()).status, 411);
}

#[test]
fn entries_outlive_a_restart() {
    let folder = TempDir::new().unwrap();
    let before = serve(folder.path());
    let (account, device) = (Account::new(), Device::new());
    let log = account.log(&["Raya", "Raya S."]);
    let key_package = device.key_package(2, b"key package").to_string();
    let publish = with_token("/v0/keypackage");
    let path = with_token(&account.path());
    assert_eq!(post(before, &path, &log).status, 200);
    assert_eq!(post(before, &publish, key_package.as_bytes()).status, 200);
    let held = get(before, &with_token(&device.path())).body;

    let after = serve(folder.path());
    assert_eq!(get(after, &path).body, log);
    assert_eq!(get(after, &with_token(&device.path())).body, held);
    assert_eq!(post(after, &path, &account.log(&["Raya"])).status, 409);
    let older = device.key_package(1, b"older").to_string();
    assert_eq!(post(after, &publish, older.as_bytes()).status, 409);
}

#[test]
fn a_slow_client_holds_up_nobody_and_is_let_go() {
    let folder = TempDir::new().unwrap();
    let at = serve(folder.path());
    let account = Account::new();
    let (path, log) = (with_token(&account.path()), account.log(&["Raya"]));

    let started = Instant::now();
    let silent: Vec<TcpStream> = (0..5).map(|_| TcpStream::connect(at).unwrap()).collect();
    let mut trickling = TcpStream::connect(at).unwrap();
    trickling.write_all(b"GET /").unwrap();
    assert_eq!(post(at, &path, &log).status, 200);
    assert_eq!(get(at, &path).body, log);
    assert!(started.elapsed() < Duration::from_secs(2));

    // Each byte arrives soon after the last, and the request as a whole never does.
    while trickling.write_all(b"x").is_ok() {
        assert!(started.elapsed() < Duration::from_secs(20), "still served");
        thread::sleep(Duration::from_millis(100));
    }
    drop(silent);
}

#[test]
fn of_several_at_once_the_longest_log_stays() {
    let folder = TempDir::new().unwrap();
    let at = serve(folder.path());
    let account = Account::new();
    let path = with_token(&account.path());
    let logs: Vec<Vec<u8>> = (1..=30).map(|n| account.log(&["Raya"; 30][..n])).collect();
    let longest = logs.last().unwrap().clone();

    let posts: Vec<_> = logs
        .into_iter()
        .map(|log| {
            // Connected first, so that they arrive together.
            let mut connection = TcpStream::connect(at).unwrap();
            let length = log.len();
            let head = format!("POST {path} HTTP/1.1\r\nContent-Length: {length}\r\n\r\n");
            thread::spawn(move || {
                connection
                    .write_all(&[head.as_bytes(), &log].concat())
                    .unwrap();
                answer(connection).status
            })
        })
        .collect();
    for post in posts {
        assert!(matches!(post.join().unwrap(), 200 | 409));
    }
    assert_eq!(get(at, &path).body, longest);
}
