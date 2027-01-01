//! What the chat app does with the directory, in as few words.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};

use account_log::{
    AccountAddr, AccountLogDraft, Context, Ed25519SigningKey, EntryData, SignedAccountLog,
};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde_json::{Value, json};

pub struct Answer {
    pub status: u16,
    pub body: Vec<u8>,
}

pub fn get(at: SocketAddr, path: &str) -> Answer {
    send(at, format!("GET {path} HTTP/1.1\r\n\r\n").as_bytes())
}

pub fn post(at: SocketAddr, path: &str, body: &[u8]) -> Answer {
    let head = format!(
        "POST {path} HTTP/1.1\r\nHost: {at}\r\ncontent-length: {}\r\n\r\n",
        body.len()
    );
    send(at, &[head.as_bytes(), body].concat())
}

pub fn send(at: SocketAddr, request: &[u8]) -> Answer {
    let mut connection = TcpStream::connect(at).unwrap();
    connection.write_all(request).unwrap();
    answer(connection)
}

pub fn answer(mut connection: TcpStream) -> Answer {
    let mut answer = Vec::new();
    connection.read_to_end(&mut answer).unwrap();
    let end = answer.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8(answer[..end].to_vec()).unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    Answer {
        status,
        body: answer[end + 4..].to_vec(),
    }
}

pub struct Account(Ed25519SigningKey);

impl Account {
    pub fn new() -> Self {
        Self(Ed25519SigningKey::generate())
    }

    pub fn path(&self) -> String {
        let address = AccountAddr::from(self.0.verifying_key());
        format!("/v1/account/{address}")
    }

    /// A log with these entries, signed by this account.
    pub fn log(&self, entries: &[&str]) -> Vec<u8> {
        let mut draft = AccountLogDraft::new();
        for entry in entries {
            let data = EntryData::Text((*entry).to_owned());
            draft.add(Context::new("chat.name").unwrap(), data).unwrap();
        }
        let payload = draft.log().encode().unwrap();
        let signature = self.0.sign(payload.as_bytes());
        SignedAccountLog { payload, signature }.to_bytes()
    }
}

pub struct Device(Ed25519SigningKey);

impl Device {
    pub fn new() -> Self {
        Self(Ed25519SigningKey::generate())
    }

    pub fn id(&self) -> String {
        AccountAddr::from(self.0.verifying_key()).to_string()
    }

    pub fn path(&self) -> String {
        format!("/v0/keypackage/{}", self.id())
    }

    /// What the device posts for a key package that it made at `time`.
    pub fn key_package(&self, time: u64, content: &[u8]) -> Value {
        let payload = [&time.to_le_bytes()[..], content].concat();
        json!({
            "device_id": self.id(),
            "payload": BASE64.encode(&payload),
            "signature": BASE64.encode(self.0.sign(&payload)),
        })
    }
}
