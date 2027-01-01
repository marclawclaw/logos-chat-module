//! How long the messages of a conversation stay once they are read. Whoever
//! chooses it tells the others in typed content of this module's own, and each
//! message says it too, so that somebody who wasn't there learns it.

use message_store::Direction;
use message_types::Timer;
use serde::{Deserialize, Serialize};

use crate::accounts::{self, ChatAccount, ConvoHandle, Display};
use crate::actions::{
    chat_message, check_can_send, check_open, check_size, mark_sending, record_typed, send,
    CoreError,
};
use crate::anonymity;
use crate::content::{self, Typed};
use crate::module::now_ms;
use crate::persistence;
use crate::revision::reload;

pub(crate) const CONTENT_TYPE: &str = "text/x-disappearing";

/// A year.
const MAX_SECONDS: u32 = 365 * 24 * 60 * 60;

/// How far ahead of ours another clock may be. A choice from further ahead counts
/// as made by then, or nobody could change it for as long.
const CLOCKS_APART_MS: u64 = 24 * 60 * 60 * 1000;

/// What travels when somebody chooses one, as JSON.
#[derive(Serialize, Deserialize)]
struct Payload {
    /// 0 for messages that stay.
    seconds: u32,
    /// When its sender chose, in milliseconds since the Unix epoch. The last
    /// choice counts, in whatever order they arrive.
    at: u64,
}

/// Fails for what no conversation can have.
pub(crate) fn validate(seconds: i64) -> Result<u32, String> {
    u32::try_from(seconds)
        .ok()
        .filter(|s| *s <= MAX_SECONDS)
        .ok_or_else(|| format!("messages can stay for 0 to {MAX_SECONDS} seconds"))
}

/// The choice `typed` tells of. `None` for other content, and for one that can't be
/// read.
pub(crate) fn read(typed: &Typed) -> Option<Timer> {
    if typed.content_type != CONTENT_TYPE {
        return None;
    }
    let Payload { seconds, at } = serde_json::from_slice(&typed.payload).ok()?;
    validate(seconds.into()).ok()?;
    Some(Timer {
        seconds,
        set_at: at,
    })
}

/// The body that tells the others.
pub(crate) fn encode(timer: Timer) -> Result<Vec<u8>, String> {
    let Timer { seconds, set_at } = timer;
    let fallback = match seconds {
        0 => "Turned off disappearing messages".to_owned(),
        s => format!("Set messages to disappear {} after they are read", span(s)),
    };
    let typed = Typed {
        content_type: CONTENT_TYPE.to_owned(),
        payload: serde_json::to_vec(&Payload {
            seconds,
            at: set_at,
        })
        .map_err(|e| e.to_string())?,
        fallback: Some(fallback),
        in_reply_to: None,
    };
    content::encode(&typed, None)
}

/// Choose how long the conversation's messages stay, for everybody. 0 is for good.
pub(crate) fn choose(convo: &ConvoHandle, seconds: i64) -> Result<(), CoreError> {
    let seconds = validate(seconds).map_err(CoreError::BadArgument)?;
    let (account, convo_id) = (accounts::find(convo.account.as_ref())?, &convo.convo_id);
    check_open(&account, convo_id)?;
    let _sending = account.lock_sends();
    let old = last(&account, convo_id);
    if old.map_or(0, |old| old.seconds) == seconds {
        return Ok(());
    }
    check_can_send()?;
    let timer = Timer {
        seconds,
        set_at: now_ms().max(old.map_or(0, |old| old.set_at + 1)),
    };
    let body = encode(timer).map_err(CoreError::BadContent)?;
    check_size(body.len(), anonymity::mix_only())?;
    let message_id = send(&account, convo_id, &body)?;
    tracing::info!("set how long messages stay in {convo_id}");
    let message = message_store::Message {
        message_id: Some(message_id.clone()),
        ..chat_message(convo_id, Direction::Sent, now_ms(), &body)
    };
    account.with_display_mut(|d| {
        if !d.state.chats.contains_key(convo_id) {
            return Ok(());
        }
        mark_sending(d, convo_id, &message_id)?;
        adopt(d, convo_id, timer);
        record_typed(d, &message, false).map(drop)
    })?;
    crate::emit_conversation_updated(&account.handle(convo_id));
    Ok(())
}

fn last(account: &ChatAccount, convo_id: &str) -> Option<Timer> {
    account.with_display(|d| d.state.chats.get(convo_id).and_then(|s| s.timer))
}

/// The timer for what is sent now.
pub(crate) fn current(account: &ChatAccount, convo_id: &str) -> Option<Timer> {
    last(account, convo_id).filter(|timer| timer.seconds > 0)
}

/// Goes by `timer` from now on if it is the last that was chosen. Returns whether
/// that changes how long messages stay. A failed write is logged.
pub(crate) fn adopt(d: &mut Display, convo_id: &str, timer: Timer) -> bool {
    let timer = from_others(timer, now_ms());
    let Some(session) = d.state.chats.get_mut(convo_id) else {
        return false;
    };
    if !is_newer(timer, session.timer) {
        return false;
    }
    let old = session.timer.replace(timer);
    let saved = d
        .chat_db
        .as_ref()
        .map(|db| persistence::save_timer(db, convo_id, timer));
    if let Some(Err(e)) = saved {
        tracing::error!("saving how long messages stay failed: {e}");
    }
    old.map_or(0, |old| old.seconds) != timer.seconds
}

/// Starts the time of the received messages `message_ids`, which were read here.
pub(crate) fn start(convo: &ConvoHandle, message_ids: &[String]) -> Result<(), CoreError> {
    let (account, convo_id) = (accounts::find(convo.account.as_ref())?, &convo.convo_id);
    account.with_display(|d| {
        let chat_db = d.chat_db.as_ref().ok_or(CoreError::NotInit)?;
        for id in message_ids {
            persistence::start_timers(chat_db, convo_id, id, false)?;
        }
        Ok(())
    })
}

/// Erases the account's messages whose time is up, and reports it.
pub(crate) fn sweep(account: &ChatAccount) {
    account.with_display_mut(|d| {
        let Some(chat_db) = d.chat_db.as_mut() else {
            return;
        };
        let gone = persistence::erase_due(chat_db, now_ms())
            .inspect_err(|e| tracing::error!("letting messages disappear failed: {e}"))
            .unwrap_or_default();
        for convo_id in gone {
            if let Err(e) = reload(d, &convo_id) {
                tracing::error!("reading a conversation anew failed: {e}");
            }
            crate::emit_messages_disappeared(&account.handle(&convo_id));
        }
    });
}

/// Whether `new` was chosen after `old`. Of two from the same moment, everybody
/// keeps the longer one.
pub(crate) fn is_newer(new: Timer, old: Option<Timer>) -> bool {
    old.is_none_or(|old| (new.set_at, new.seconds) > (old.set_at, old.seconds))
}

/// `timer` as another's message gave it, chosen `now_ms` or not much later.
pub(crate) fn from_others(timer: Timer, now_ms: u64) -> Timer {
    Timer {
        set_at: timer.set_at.min(now_ms + CLOCKS_APART_MS),
        ..timer
    }
}

fn span(seconds: u32) -> String {
    const UNITS: [(u32, &str); 4] = [
        (86_400, "day"),
        (3_600, "hour"),
        (60, "minute"),
        (1, "second"),
    ];
    let (n, unit) = UNITS
        .into_iter()
        .find(|(size, _)| seconds.is_multiple_of(*size))
        .map_or((seconds, "second"), |(size, unit)| (seconds / size, unit));
    format!("{n} {unit}{}", if n == 1 { "" } else { "s" })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::content::Body;

    #[test]
    fn a_choice_reads_back_as_sent() {
        for (seconds, fallback) in [
            (0, "Turned off disappearing messages"),
            (
                86_400,
                "Set messages to disappear 1 day after they are read",
            ),
            (
                5_400,
                "Set messages to disappear 90 minutes after they are read",
            ),
        ] {
            let timer = Timer {
                seconds,
                set_at: 42,
            };
            let Body::Typed(typed) = content::read(&encode(timer).unwrap()) else {
                panic!("not typed");
            };
            assert_eq!(read(&typed), Some(timer));
            assert_eq!(typed.fallback.as_deref(), Some(fallback));
        }
    }

    #[test]
    fn a_time_is_at_most_a_year() {
        assert_eq!(validate(0), Ok(0));
        assert_eq!(validate(MAX_SECONDS.into()), Ok(MAX_SECONDS));
        for bad in [-1, i64::from(MAX_SECONDS) + 1, i64::MAX] {
            assert!(validate(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_clock_far_ahead_does_not_settle_it_for_good() {
        let far = Timer {
            seconds: 1,
            set_at: u64::MAX,
        };
        assert_eq!(from_others(far, 1_000).set_at, 1_000 + CLOCKS_APART_MS);
        let fair = Timer { set_at: 900, ..far };
        assert_eq!(from_others(fair, 1_000), fair);
    }
}
