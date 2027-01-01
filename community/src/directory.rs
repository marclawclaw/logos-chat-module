//! The contact directory: each account's log, and each device's key package, by
//! which others start a chat with it.
//!
//! ```text
//! POST /<token>/v0/keypackage            {device_id, payload, signature}
//! GET  /<token>/v0/keypackage/<device>   {payload, signature}
//! POST /<token>/v1/account/<address>     signature || payload
//! GET  /<token>/v1/account/<address>     signature || payload
//! ```
//!
//! Clients check what they get, so a wrong entry can't deceive them. The checks
//! here keep a member from taking another's entry away.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

use account_log::{
    AccountAddr, AccountRecord, Ed25519VerifyingKey, LogFreshness, MAX_PAYLOAD_BYTES, Outcome,
    SignedAccountLog,
};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::{Deserialize, Serialize};

use crate::Result;
use crate::data_dir::{self, private_folder};
use crate::http::{Request, Response};

const SIGNATURE_BYTES: usize = 64;
const MAX_ACCOUNT_BYTES: usize = SIGNATURE_BYTES + MAX_PAYLOAD_BYTES;
/// For the JSON around a key package, which itself has a few hundred bytes.
const MAX_KEY_PACKAGE_BYTES: usize = 64 * 1024;

pub struct Directory {
    token: String,
    accounts: PathBuf,
    key_packages: PathBuf,
    /// Held while an entry is compared with the one it replaces.
    writing: Mutex<()>,
}

#[derive(Deserialize)]
struct PostedKeyPackage {
    device_id: String,
    payload: String,
    signature: String,
}

#[derive(Serialize)]
struct KeyPackage {
    payload: String,
    signature: String,
}

impl Directory {
    /// The directory kept in `folder`, for those who know `token`.
    pub fn open(folder: &Path, token: &str) -> Result<Self> {
        let open = |kind: &str| -> Result<PathBuf> {
            let folder = folder.join(kind);
            private_folder(&folder)
                .map_err(|e| format!("can't make the folder {}: {e}", folder.display()))?;
            Ok(folder)
        };
        Ok(Self {
            token: token.to_owned(),
            accounts: open("accounts")?,
            key_packages: open("key-packages")?,
            writing: Mutex::new(()),
        })
    }

    pub fn answer(&self, request: &mut Request) -> Response {
        self.route(request).unwrap_or_else(|refusal| refusal)
    }

    fn route(&self, request: &mut Request) -> Result<Response, Response> {
        let path = request.path.clone();
        let path: Vec<&str> = path.split('/').collect();
        let ["", token, path @ ..] = &path[..] else {
            return Err(not_found());
        };
        if !same(token, &self.token) {
            return Err(not_found());
        }
        match (request.method.as_str(), path) {
            ("POST", ["v0", "keypackage"]) => {
                self.keep_key_package(&request.body(MAX_KEY_PACKAGE_BYTES)?)
            }
            ("GET", ["v0", "keypackage", device]) => self.key_package(&key(device)?),
            ("POST", ["v1", "account", address]) => {
                self.keep_account(key(address)?, &request.body(MAX_ACCOUNT_BYTES)?)
            }
            ("GET", ["v1", "account", address]) => {
                let entry = read(&self.accounts.join(key(address)?.to_string()))?;
                entry.map(Response::bytes).ok_or_else(not_found)
            }
            _ => Err(not_found()),
        }
    }

    fn keep_account(&self, address: AccountAddr, body: &[u8]) -> Result<Response, Response> {
        let log = SignedAccountLog::from_bytes(body).map_err(|e| invalid(&e.to_string()))?;
        let file = self.accounts.join(address.to_string());

        let _writing = self.lock();
        let record = match read(&file)? {
            None => AccountRecord::new(address, log).map_err(|e| invalid(&e.to_string()))?,
            Some(held) => {
                let held = SignedAccountLog::from_bytes(&held)
                    .and_then(|held| AccountRecord::new(address, held))
                    .map_err(|e| failed(&format!("holds a damaged account: {e}")))?;
                let update = held.update(log);
                match update.outcome {
                    Outcome::Updated => update.record,
                    Outcome::Unchanged(LogFreshness::Identical) => return Ok(kept()),
                    Outcome::Unchanged(_) => {
                        return Err(outdated("the log does not extend the one held"));
                    }
                    Outcome::SignatureInvalid => return Err(wrong_signature()),
                    Outcome::Malformed(e) => return Err(invalid(&e.to_string())),
                }
            }
        };
        write(&file, &record.signed_log().to_bytes())
    }

    fn keep_key_package(&self, body: &[u8]) -> Result<Response, Response> {
        let malformed = || invalid("not a signed key package");
        let posted: PostedKeyPackage = serde_json::from_slice(body).map_err(|_| malformed())?;
        let device = key(&posted.device_id).map_err(|_| malformed())?;
        let payload = BASE64.decode(&posted.payload).map_err(|_| malformed())?;
        let signature = BASE64.decode(&posted.signature).map_err(|_| malformed())?;
        let signature: [u8; SIGNATURE_BYTES] = signature.try_into().map_err(|_| malformed())?;
        let made = made_at(&payload).ok_or_else(malformed)?;
        Ed25519VerifyingKey::from_canonical_slice(device.to_bytes())
            .and_then(|device| device.verify(&payload, &signature.into()))
            .map_err(|_| wrong_signature())?;
        let entry = [&signature[..], &payload].concat();
        let file = self.key_packages.join(device.to_string());

        let _writing = self.lock();
        if let Some(held) = read(&file)? {
            if held == entry {
                return Ok(kept());
            }
            let (_, held) = signed(&held)?;
            if made_at(held) > Some(made) {
                return Err(outdated("the key package is older than the one held"));
            }
        }
        write(&file, &entry)
    }

    fn key_package(&self, device: &AccountAddr) -> Result<Response, Response> {
        let entry = read(&self.key_packages.join(device.to_string()))?.ok_or_else(not_found)?;
        let (signature, payload) = signed(&entry)?;
        let found = KeyPackage {
            payload: BASE64.encode(payload),
            signature: BASE64.encode(signature),
        };
        let found = serde_json::to_vec(&found).map_err(|e| failed(&e.to_string()))?;
        Ok(Response::json(found))
    }

    fn lock(&self) -> MutexGuard<'_, ()> {
        self.writing.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The key that an entry goes by. An account's address and a device's id have
/// the same form, a public key in lowercase hex.
fn key(text: &str) -> Result<AccountAddr, Response> {
    text.parse().map_err(|_| not_found())
}

/// When a key package was made, in milliseconds since 1970 by its device's
/// clock. Its payload begins with that.
fn made_at(payload: &[u8]) -> Option<u64> {
    payload.first_chunk().copied().map(u64::from_le_bytes)
}

/// The signature and the payload of an entry on disk.
fn signed(entry: &[u8]) -> Result<(&[u8], &[u8]), Response> {
    entry
        .split_at_checked(SIGNATURE_BYTES)
        .ok_or_else(|| failed("holds a damaged key package"))
}

/// Whether the two are equal, in a time that doesn't tell where they differ.
fn same(a: &str, b: &str) -> bool {
    let differing = |(a, b): (u8, u8)| a ^ b;
    a.len() == b.len()
        && a.bytes()
            .zip(b.bytes())
            .map(differing)
            .fold(0, |d, x| d | x)
            == 0
}

fn read(file: &Path) -> Result<Option<Vec<u8>>, Response> {
    match fs::read(file) {
        Ok(entry) => Ok(Some(entry)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(failed(&format!("can't read an entry: {e}"))),
    }
}

fn write(file: &Path, entry: &[u8]) -> Result<Response, Response> {
    data_dir::write(file, entry).map_err(|e| failed(&format!("can't write an entry: {e}")))?;
    Ok(kept())
}

fn kept() -> Response {
    Response::text(200, "")
}

fn not_found() -> Response {
    Response::text(404, "")
}

fn invalid(why: &str) -> Response {
    Response::text(400, why)
}

fn wrong_signature() -> Response {
    invalid("the signature is not by the key the entry is for")
}

fn outdated(why: &str) -> Response {
    Response::text(409, why)
}

/// For trouble on this machine. What happened is for whoever runs it, so it is
/// logged, without saying whose entry it was.
fn failed(what: &str) -> Response {
    eprintln!("phi-community-server: the contact directory {what}");
    Response::text(500, "")
}
