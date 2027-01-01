//! The computers that run an account: the installations its log endorses.
//!
//! Each one keeps its own conversations' keys and only the account's key is shared,
//! through a backup (see [`crate::backup`]). Nothing tells an installation that
//! another one started, so each looks at the account's log from time to time
//! ([`Watch`]), and has libchat invite the new ones to its conversations.

use std::time::{Duration, Instant};

use account_log::{AccountEntry, AccountLog, AccountLogDraft, AccountLogError, EntryData};
use logos_account::{AccountError, AccountResolver, ChatRead, Ed25519VerifyingKey, ProfileRead};

use crate::accounts::{self, ChatAccount, Display};
use crate::actions::CoreError;
use crate::{persistence, Device};

/// How often an account looks at its own log.
const LOOK_EVERY: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 60 });

/// How often libchat reads the log too while there are several installations. It
/// forgets what it read after a while (`actions::AUTH_CACHE_TTL`), and invites only
/// those it knows of.
const TELL_EVERY: Duration = Duration::from_secs(5 * 60);

/// What an account's log says of its installations, as it was last read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Devices {
    /// The installation here, `None` before the account started.
    own: Option<Ed25519VerifyingKey>,
    /// Those the log endorses, oldest first. Empty before it was read.
    endorsed: Vec<Ed25519VerifyingKey>,
    /// The log revoked the one here.
    removed: bool,
    /// How many entries the log had. It only grows, so a shorter one is an older one.
    entries: usize,
}

impl Devices {
    pub(crate) fn of(own: &Ed25519VerifyingKey, log: Option<&AccountLog>) -> Self {
        let Some(log) = log else {
            return Self {
                own: Some(own.clone()),
                ..Self::default()
            };
        };
        let endorsed = log.chat_signers();
        Self {
            removed: !endorsed.contains(own) && log.revoked_chat_signers().contains(own),
            own: Some(own.clone()),
            endorsed,
            entries: entries(log),
        }
    }

    /// Whether another computer removed this one from the account.
    pub(crate) fn is_removed(&self) -> bool {
        self.removed
    }

    /// Takes `other`, of the same installation, if it read more of the log.
    pub(crate) fn keep_newer(&mut self, other: Self) {
        if other.entries > self.entries {
            *self = other;
        }
    }

    fn others(&self) -> impl Iterator<Item = &Ed25519VerifyingKey> {
        self.endorsed
            .iter()
            .filter(|key| self.own.as_ref() != Some(key))
    }

    pub(crate) fn list(&self) -> Vec<Device> {
        let own = self.own.iter().filter(|own| !self.endorsed.contains(own));
        let own = own.filter(|_| !self.removed);
        let list = self.endorsed.iter().chain(own);
        list.map(|key| Device {
            id: id(key),
            own: self.own.as_ref() == Some(key),
        })
        .collect()
    }
}

fn id(key: &Ed25519VerifyingKey) -> String {
    hex::encode(key.to_bytes())
}

fn entries(log: &AccountLog) -> usize {
    AccountLogDraft::from_log(log).map_or(0, |draft| draft.entries().len())
}

/// The indices of the entries in `log` that endorse the chat signers `is_meant`
/// picks, which is what a revoke names.
pub(crate) fn signer_entries(
    log: &AccountLog,
    is_meant: impl Fn(&Ed25519VerifyingKey) -> bool,
) -> Result<Vec<u32>, AccountLogError> {
    let signers: Vec<[u8; 32]> = log
        .chat_signers()
        .iter()
        .filter(|key| is_meant(key))
        .map(|key| key.to_bytes())
        .collect();
    // Matched by key alone: only this module writes this account's log, and its
    // drafts never leave a key live twice, so each key names one entry.
    Ok(AccountLogDraft::from_log(log)?
        .live_entries()
        .into_iter()
        .filter_map(|live| match live.entry {
            AccountEntry::Add {
                data: EntryData::Ed25519Key(key),
                ..
            } if signers.contains(key) => Some(live.index),
            _ => None,
        })
        .collect())
}

/// The account's computers, as the one named `account` last heard.
pub(crate) fn list(account: &str) -> Vec<Device> {
    match accounts::find_named(account) {
        Ok(account) => account.with_display(|d| d.devices.list()),
        Err(_) => Vec::new(),
    }
}

/// Takes the computer `device` off the account.
pub(crate) fn remove(account: &ChatAccount, device: &str) -> Result<(), CoreError> {
    if account
        .with_display(|d| d.devices.own.as_ref().map(id))
        .as_deref()
        == Some(device)
    {
        return Err(CoreError::BadArgument(
            "this is the computer you are on; remove it from another one".into(),
        ));
    }
    revoke(account, |key| id(key) == device)?;
    tracing::info!("removed another installation of the account");
    Ok(())
}

/// Takes the computer here off an account that runs on others too, which then stop
/// writing to it. One that runs nowhere else keeps its seat in its groups, and can
/// be brought back from a backup.
pub(crate) fn give_up_own(account: &ChatAccount) -> Result<(), CoreError> {
    let (own, others) =
        account.with_display(|d| (d.devices.own.clone(), d.devices.others().count()));
    if others == 0 {
        return Ok(());
    }
    revoke(account, |key| own.as_ref() == Some(key))
}

fn revoke(
    account: &ChatAccount,
    is_meant: impl Fn(&Ed25519VerifyingKey) -> bool,
) -> Result<(), CoreError> {
    let log = account.with_state(|state| {
        let mut resolver = AccountResolver::new(state.registry.clone());
        let log = resolver.resolve(&account.address)?;
        let entries = match log {
            Some(log) => signer_entries(log.log(), is_meant).map_err(AccountError::from)?,
            None => Vec::new(),
        };
        if entries.is_empty() {
            return Err(CoreError::NoDevice);
        }
        let update = state.account.update();
        let update = entries.into_iter().fold(update, |u, entry| u.revoke(entry));
        let signed = update.publish()?;
        Ok(signed
            .verify(&account.address)
            .map_err(AccountError::from)?)
    })??;
    heard(account, &log);
    Ok(())
}

/// Looks at the log of an account that runs here.
#[derive(Debug, Default)]
pub(crate) struct Watch {
    looked: Option<Instant>,
    /// When libchat last read the log for us.
    told: Option<Instant>,
}

impl Watch {
    /// Reads the log of `account` when it is time to, and has libchat read it when it
    /// names a new installation.
    pub(crate) fn look(&mut self, account: &ChatAccount) {
        if self.looked.is_some_and(|at| at.elapsed() < LOOK_EVERY) {
            return;
        }
        self.looked = Some(Instant::now());
        let changed = match refresh(account) {
            Ok(changed) => changed,
            Err(e) => {
                tracing::debug!("reading the account's own log failed: {e}");
                return;
            }
        };
        let (removed, alone) = account.with_display(|d| {
            let devices = &d.devices;
            (devices.removed, devices.others().next().is_none())
        });
        let is_due = self.told.is_none_or(|at| at.elapsed() >= TELL_EVERY);
        if removed || !(changed || (is_due && !alone)) {
            return;
        }
        match account.with_client(|client| client.refresh_own_installations()) {
            Ok(Ok(_)) => self.told = Some(Instant::now()),
            Ok(Err(e)) => {
                tracing::debug!("libchat can't read the account's own log: {e}");
                self.told = None;
            }
            Err(_) => {}
        }
    }
}

/// Reads the account's log. Returns whether its installations changed.
fn refresh(account: &ChatAccount) -> Result<bool, CoreError> {
    let registry = account.with_state(|state| state.registry.clone())?;
    let mut resolver = AccountResolver::new(registry);
    let log = resolver.resolve(&account.address)?;
    Ok(log.is_some_and(|log| heard(account, log.log())))
}

/// Takes over what `log`, the account's own, says, and raises what changed. Another
/// computer may have written it. Returns whether the installations changed.
pub(crate) fn heard(account: &ChatAccount, log: &AccountLog) -> bool {
    let Some(news) = account.with_display_mut(|d| take_over(d, log)) else {
        return false;
    };
    let address = account.address.to_string();
    if let Some(name) = news.name {
        crate::emit_display_name_changed(&address, &name);
    }
    if news.devices {
        crate::emit_devices_changed(&address);
    }
    if news.removed {
        tracing::warn!("this installation's account removed it");
        crate::emit_accounts_changed();
    }
    news.devices
}

#[derive(Default)]
struct News {
    name: Option<String>,
    devices: bool,
    removed: bool,
}

/// `None` for a log no newer than the one known.
fn take_over(d: &mut Display, log: &AccountLog) -> Option<News> {
    let devices = Devices::of(d.devices.own.as_ref()?, Some(log));
    if devices.entries <= d.devices.entries {
        return None;
    }
    let mut news = News {
        devices: devices.endorsed != d.devices.endorsed,
        removed: devices.removed && !d.devices.removed,
        name: None,
    };
    d.devices = devices;
    let name = log.display_name().unwrap_or_default();
    if d.own_name != name {
        d.own_name = name.to_owned();
        let db = d.chat_db.as_ref();
        if let Some(Err(e)) = db.map(|db| persistence::save_account_name(db, name)) {
            // Only a start without the registry reads it.
            tracing::error!("keeping the account's name failed: {e}");
        }
        news.name = Some(d.own_name.clone());
    }
    Some(news)
}
