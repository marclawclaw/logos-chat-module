//! What an author makes of a message afterwards: another text, or nothing. It
//! travels as typed content that names the message in the envelope's
//! `in_reply_to`, as a reaction does. Logos defines none, so the content types and
//! their payloads are this module's.

use message_types::Timer;
use serde::{Deserialize, Serialize};

use crate::accounts::{self, ChatAccount, ConvoHandle, Display};
use crate::actions::{
    check_can_send, check_open, check_size, mark_sending, message_states, send, sent_under,
    CoreError,
};
use crate::anonymity;
use crate::content::{self, Typed};
use crate::persistence::{self, Author, Kind};

pub(crate) const EDIT: &str = "text/x-edit";
pub(crate) const DELETION: &str = "text/x-deletion";

/// How many messages one deletion names beside the first. Their ids then fit in
/// what the mix network carries whole, which is about 1,400 bytes.
pub(crate) const MAX_ALSO: usize = 14;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Revision {
    /// The message it is of.
    pub message_id: String,
    pub change: Change,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Change {
    Edit(Edit),
    Deletion(Deletion),
}

/// What an edit's payload holds, as JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Edit {
    pub text: String,
    /// When its author did, in milliseconds since the Unix epoch. The last one
    /// counts, in whatever order they arrive.
    pub at: u64,
}

/// What a deletion's payload holds, as JSON. Nothing undoes one, so it has no time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Deletion {
    /// Messages that go without a trace, as the named one stands for them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub also: Vec<String>,
}

impl Revision {
    /// The revision `typed` is. `None` for other content, and for one that can't be
    /// read.
    pub(crate) fn read(typed: &Typed) -> Option<Self> {
        let change = match typed.content_type.as_str() {
            EDIT => {
                let edit: Edit = serde_json::from_slice(&typed.payload).ok()?;
                (!edit.text.is_empty()).then_some(Change::Edit(edit))?
            }
            DELETION => Change::Deletion(serde_json::from_slice(&typed.payload).ok()?),
            _ => return None,
        };
        Some(Self {
            message_id: typed.in_reply_to.clone()?,
            change,
        })
    }

    /// The body to send. An app that knows the envelope and not the content type
    /// shows the fallback. `timer` is the message's own, for an app that gets the
    /// edit without the message.
    pub(crate) fn encode(&self, timer: Option<Timer>) -> Result<Vec<u8>, String> {
        let (content_type, payload, fallback) = match &self.change {
            Change::Edit(edit) => (
                EDIT,
                serde_json::to_vec(edit),
                format!("Edited: {}", edit.text),
            ),
            Change::Deletion(deletion) => (
                DELETION,
                serde_json::to_vec(deletion),
                "Deleted a message".to_owned(),
            ),
        };
        let typed = Typed {
            content_type: content_type.to_owned(),
            payload: payload.map_err(|e| e.to_string())?,
            fallback: Some(fallback),
            in_reply_to: Some(self.message_id.clone()),
        };
        content::encode(&typed, timer)
    }
}

/// Give the text `message_id` of the account other words, here and for everybody.
pub(crate) fn edit(convo: &ConvoHandle, message_id: &str, text: &str) -> Result<(), CoreError> {
    if text.is_empty() {
        return refuse("it would be empty; delete it instead");
    }
    let (account, convo_id) = (accounts::find(convo.account.as_ref())?, &convo.convo_id);
    check_open(&account, convo_id)?;
    let own = account.address.to_string();
    let _sending = account.lock_sends();
    let plan = account.with_display(|d| {
        check_own(d, convo_id, message_id, &own)?;
        let session = d.state.chats.get(convo_id).ok_or(CoreError::NotFound)?;
        let mut texts = session.messages.iter();
        let Some(old) = texts.find(|m| m.message_id.as_deref() == Some(message_id)) else {
            return refuse("it is not a text");
        };
        if old.content == text {
            return Ok(None);
        }
        let states = message_states(d, convo_id);
        if states.carriers(Some(message_id)).is_empty() {
            match states.sent(Some(message_id), old.delivered).status {
                "sending" => return refuse("it is still being sent"),
                "failed" => return refuse("it was not sent; send it again first"),
                _ => {}
            }
        }
        let chat_db = d.chat_db.as_ref().ok_or(CoreError::NotInit)?;
        let at = persistence::next_edit_at(chat_db, convo_id, message_id, &own)?;
        Ok(Some((at, states.disappears(Kind::Text, old.seq))))
    })?;
    let Some((at, disappears)) = plan else {
        return Ok(());
    };
    check_can_send()?;
    let edit = Edit {
        text: text.to_owned(),
        at,
    };
    let revision = Revision {
        message_id: message_id.to_owned(),
        change: Change::Edit(edit.clone()),
    };
    // It says only how long to wait for the message, and chooses nothing.
    let timer = disappears.map(|d| Timer {
        seconds: d.seconds,
        set_at: 0,
    });
    let sent_as = revision.send(&account, convo_id, timer)?;
    account.with_display_mut(|d| {
        mark_sending(d, convo_id, &sent_as)?;
        let author = Author {
            address: &own,
            is_own: true,
        };
        let chat_db = d.chat_db.as_mut().ok_or(CoreError::NotInit)?;
        let sent_as = Some(sent_as.as_str());
        persistence::record_edit(chat_db, convo_id, message_id, author, &edit, sent_as, None)?;
        reload(d, convo_id)
    })?;
    crate::emit_message_changed(&account.handle(convo_id), message_id);
    Ok(())
}

/// Delete messages of the account, here and for everybody. The first stays listed
/// as deleted, in place of them all.
pub(crate) fn delete(convo: &ConvoHandle, message_ids: &[String]) -> Result<(), CoreError> {
    let (account, convo_id) = (accounts::find(convo.account.as_ref())?, &convo.convo_id);
    check_open(&account, convo_id)?;
    let own = account.address.to_string();
    let _sending = account.lock_sends();
    let ids = account.with_display(|d| {
        let states = message_states(d, convo_id);
        let mut ids: Vec<&String> = Vec::new();
        for id in message_ids {
            if ids.contains(&id) || states.is_deleted(id) {
                continue;
            }
            check_own(d, convo_id, id, &own)?;
            ids.push(id);
        }
        Ok::<_, CoreError>(ids)
    })?;
    let Some((stand_in, others)) = ids.split_first() else {
        return Ok(());
    };
    check_can_send()?;
    let mut chunks: Vec<&[&String]> = others.chunks(MAX_ALSO).collect();
    if chunks.is_empty() {
        chunks.push(&[]);
    }
    let handle = account.handle(convo_id);
    for also in chunks {
        let also: Vec<String> = also.iter().map(|id| (*id).clone()).collect();
        let revision = Revision {
            message_id: (*stand_in).clone(),
            change: Change::Deletion(Deletion { also: also.clone() }),
        };
        let sent_as = revision.send(&account, convo_id, None)?;
        let changed = account.with_display_mut(|d| {
            mark_sending(d, convo_id, &sent_as)?;
            let author = Author {
                address: &own,
                is_own: true,
            };
            let chat_db = d.chat_db.as_mut().ok_or(CoreError::NotInit)?;
            let sent_as = Some(sent_as.as_str());
            let changed =
                persistence::record_deletion(chat_db, convo_id, stand_in, &also, author, sent_as)?;
            reload(d, convo_id)?;
            Ok::<_, CoreError>(changed)
        })?;
        for id in changed {
            crate::emit_message_changed(&handle, &id);
        }
    }
    Ok(())
}

impl Revision {
    /// Encrypts and publishes it. Returns its own message id. The caller holds
    /// [`ChatAccount::lock_sends`].
    fn send(
        &self,
        account: &ChatAccount,
        convo_id: &str,
        timer: Option<Timer>,
    ) -> Result<String, CoreError> {
        let body = self.encode(timer).map_err(CoreError::BadContent)?;
        check_size(body.len(), anonymity::mix_only())?;
        let sent_as = send(account, convo_id, &body)?;
        tracing::info!("sent an edit or a deletion to {convo_id}");
        Ok(sent_as)
    }
}

fn refuse<T>(why: &str) -> Result<T, CoreError> {
    Err(CoreError::CannotRevise(why.to_owned()))
}

/// Fails unless `message_id` names one message that is there, and the account at
/// `own` wrote it.
fn check_own(d: &Display, convo_id: &str, message_id: &str, own: &str) -> Result<(), CoreError> {
    if message_states(d, convo_id).is_deleted(message_id) {
        return refuse("it is deleted");
    }
    if sent_under(d, convo_id, message_id)? > 1 {
        return refuse("several messages with the same text share its id");
    }
    let chat_db = d.chat_db.as_ref().ok_or(CoreError::NotInit)?;
    let senders = persistence::senders(chat_db, convo_id, message_id)?;
    if senders.is_empty() {
        return Err(CoreError::NoMessage);
    }
    let is_own = |sender: &Option<String>| sender.as_deref().is_none_or(|s| s == own);
    match senders.iter().all(is_own) {
        true => Ok(()),
        false => refuse("somebody else wrote it"),
    }
}

/// Records what the account at `sender` made of a message of theirs, and reports a
/// change. `timer` is the one that came with an edit.
pub(crate) fn record_received(
    account: &ChatAccount,
    d: &mut Display,
    convo_id: &str,
    sender: &str,
    revision: &Revision,
    timer: Option<Timer>,
) -> Result<(), CoreError> {
    let author = Author {
        address: sender,
        is_own: sender == account.address.to_string(),
    };
    let message_id = revision.message_id.as_str();
    let chat_db = d.chat_db.as_mut().ok_or(CoreError::NotInit)?;
    let changed = match &revision.change {
        Change::Edit(edit) => {
            let wait_ms = timer.map(|timer| u64::from(timer.seconds) * 1000);
            let is_news = persistence::record_edit(
                chat_db, convo_id, message_id, author, edit, None, wait_ms,
            )?;
            is_news.then(|| message_id.to_owned()).into_iter().collect()
        }
        Change::Deletion(Deletion { also }) => {
            persistence::record_deletion(chat_db, convo_id, message_id, also, author, None)?
        }
    };
    if changed.is_empty() {
        return Ok(());
    }
    reload(d, convo_id)?;
    for id in changed {
        crate::emit_message_changed(&account.handle(convo_id), &id);
    }
    Ok(())
}

/// Reads the texts of a conversation anew. No-op for one that is gone.
pub(crate) fn reload(d: &mut Display, convo_id: &str) -> Result<(), CoreError> {
    let chat_db = d.chat_db.as_ref().ok_or(CoreError::NotInit)?;
    if let Some(session) = d.state.chats.get_mut(convo_id) {
        persistence::reload_messages(chat_db, session)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::content::Body;

    fn typed(body: &[u8]) -> Typed {
        match content::read(body) {
            Body::Typed(typed) => typed,
            text => panic!("a revision read as {text:?}"),
        }
    }

    fn edit(text: &str) -> Revision {
        Revision {
            message_id: "a1b2".into(),
            change: Change::Edit(Edit {
                text: text.into(),
                at: 42,
            }),
        }
    }

    fn deletion(also: Vec<String>) -> Revision {
        Revision {
            message_id: "a1b2".into(),
            change: Change::Deletion(Deletion { also }),
        }
    }

    #[test]
    fn a_revision_reads_back_as_sent() {
        for (revision, payload, fallback) in [
            (edit("hi"), r#"{"text":"hi","at":42}"#, "Edited: hi"),
            (deletion(vec![]), "{}", "Deleted a message"),
            (
                deletion(vec!["c3".into()]),
                r#"{"also":["c3"]}"#,
                "Deleted a message",
            ),
        ] {
            let typed = typed(&revision.encode(None).unwrap());
            assert_eq!(typed.payload, payload.as_bytes());
            assert_eq!(typed.fallback.as_deref(), Some(fallback));
            assert_eq!(Revision::read(&typed), Some(revision));
        }
    }

    #[test]
    fn what_is_no_revision_is_not_read_as_one() {
        let good = typed(&edit("hi").encode(None).unwrap());
        for broken in [
            Typed {
                content_type: "image/webp".into(),
                ..good.clone()
            },
            Typed {
                in_reply_to: None,
                ..good.clone()
            },
            Typed {
                payload: br#"{"text":"","at":1}"#.to_vec(),
                ..good.clone()
            },
            Typed {
                payload: b"hi".to_vec(),
                ..good
            },
        ] {
            assert_eq!(Revision::read(&broken), None, "{broken:?}");
        }
    }

    #[test]
    fn the_largest_deletion_goes_through_the_mix_network_whole() {
        let ids = vec!["f".repeat(64); MAX_ALSO];
        assert!(deletion(ids).encode(None).unwrap().len() <= 1_300);
    }
}
