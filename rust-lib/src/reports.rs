//! What became of each payload this module published, on its way to libchat and
//! to the caller.
//!
//! delivery_module answers for each message. libchat wants one answer for each
//! payload, which can be several messages (see `mix_parts`), and the caller
//! wants to know which of its chat messages was not sent.
//!
//! What is published after a payload in parts waits until that payload is out.
//! Mixed messages overtake each other, and a payload that large is an invite or
//! a group change: a message that arrives before the invite to its conversation
//! finds no one listening, and is lost.

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crossbeam_channel::Sender;
use logos_generic_chat::{DeliveryInfo, DeliveryReport, PublishReceipt};

use crate::mix_parts;
use crate::privacy::Scope;

/// What delivery_module reported of one message: the id it reached the network
/// under, where that is readable, or why it did not.
pub(crate) type Outcome = Result<Option<DeliveryInfo>, String>;

/// How many outcomes are kept for a chat message not named yet. It is named
/// right after its send returns, so only the sends of that moment count.
const UNNAMED_OUTCOMES: usize = 200;

/// How long a payload in parts can hold back what follows it. delivery_module
/// gives up on a message after 15 seconds, so this only matters when it never
/// says what became of one.
const LONGEST_HOLD: Duration = Duration::from_secs(30);

#[derive(Clone, Debug)]
pub(crate) struct Reports {
    /// Where libchat learns each payload's outcome.
    tx: Sender<DeliveryReport>,
    state: Arc<Mutex<State>>,
    scope: Scope,
}

/// The payloads a send of the client handed over, which carry one chat message.
pub(crate) struct Published {
    pub(crate) reports: Reports,
    pub(crate) receipts: Vec<PublishReceipt>,
}

impl Published {
    /// Names that message, so the caller hears when one of the payloads fails, or
    /// has failed already. After the message is recorded and reported sent, so the
    /// caller hears of it first. `handle` is how callers name its conversation.
    pub(crate) fn name(self, handle: &str, message_id: &str) {
        let message = MessageRef {
            handle: handle.to_owned(),
            message_id: message_id.to_owned(),
        };
        self.reports.name(self.receipts, message);
    }
}

#[derive(Debug, Default)]
struct State {
    /// The payload each part belongs to, and the part's place in it.
    parts: HashMap<PublishReceipt, (PublishReceipt, usize)>,
    /// The payloads in parts that are under way.
    split: HashMap<PublishReceipt, Split>,
    /// Payloads that wait for those, in the order they were published.
    held: VecDeque<Held>,
    /// The chat message each unsettled payload carries.
    messages: HashMap<PublishReceipt, MessageRef>,
    /// Settled payloads no chat message was named for, oldest first, with the
    /// reason of a failure.
    unnamed: VecDeque<(PublishReceipt, Option<String>)>,
}

#[derive(Debug)]
struct Split {
    /// The id of each part, once learned.
    ids: Vec<Option<Option<DeliveryInfo>>>,
    since: Instant,
}

/// A payload that is ready to go.
struct Held {
    payload: PublishReceipt,
    /// The messages that carry it, in order, when they are several.
    parts: Vec<PublishReceipt>,
    send: Box<dyn FnOnce() + Send>,
}

impl fmt::Debug for Held {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Held")
            .field("payload", &self.payload)
            .finish_non_exhaustive()
    }
}

/// A chat message this installation sent.
#[derive(Clone, Debug, PartialEq, Eq)]
struct MessageRef {
    /// How callers name its conversation.
    handle: String,
    message_id: String,
}

impl State {
    /// The next payload to send, unless one in parts is under way at `now`.
    fn next(&mut self, now: Instant) -> Option<Box<dyn FnOnce() + Send>> {
        let under_way = |split: &Split| now.duration_since(split.since) < LONGEST_HOLD;
        if self.split.values().any(under_way) {
            return None;
        }
        let Held {
            payload,
            parts,
            send,
        } = self.held.pop_front()?;
        if !parts.is_empty() {
            let ids = vec![None; parts.len()];
            self.split
                .insert(payload.clone(), Split { ids, since: now });
            for (place, part) in parts.into_iter().enumerate() {
                self.parts.insert(part, (payload.clone(), place));
            }
        }
        Some(send)
    }

    /// Takes one message's outcome. Returns the payload's, once it is known.
    fn settle(
        &mut self,
        receipt: PublishReceipt,
        outcome: Outcome,
    ) -> Option<(PublishReceipt, Outcome)> {
        let Some((payload, place)) = self.parts.remove(&receipt) else {
            return Some((receipt, outcome));
        };
        // Gone once another part failed: the payload's outcome is already out.
        let ids = &mut self.split.get_mut(&payload)?.ids;
        let outcome = match outcome {
            Ok(id) => {
                ids[place] = Some(id);
                if ids.iter().any(Option::is_none) {
                    return None;
                }
                let ids = self.split.remove(&payload)?.ids;
                Ok(mix_parts::join_ids(ids.into_iter().map(Option::flatten)))
            }
            Err(reason) => {
                self.split.remove(&payload);
                Err(reason)
            }
        };
        Some((payload, outcome))
    }

    /// The chat message to report as not sent, now that its payload has an
    /// outcome.
    fn unsent(&mut self, payload: &PublishReceipt, failure: Option<&String>) -> Option<MessageRef> {
        let Some(message) = self.messages.remove(payload) else {
            if self.unnamed.len() == UNNAMED_OUTCOMES {
                self.unnamed.pop_front();
            }
            self.unnamed.push_back((payload.clone(), failure.cloned()));
            return None;
        };
        failure.map(|_| message)
    }

    /// Names the chat message `payload` carries. Returns the reason when it has
    /// already failed.
    fn name(&mut self, payload: PublishReceipt, message: MessageRef) -> Option<String> {
        let settled = self.unnamed.iter().position(|(r, _)| *r == payload);
        match settled.and_then(|at| self.unnamed.remove(at)) {
            Some((_, failure)) => failure,
            None => {
                self.messages.insert(payload, message);
                None
            }
        }
    }
}

impl Reports {
    pub(crate) fn new(tx: Sender<DeliveryReport>, scope: Scope) -> Self {
        Self {
            tx,
            scope,
            state: Arc::default(),
        }
    }

    /// Calls `send`, which sends `payload`, once no payload in parts is under way.
    /// `parts` are the messages that carry it, in order, when they are several.
    pub(crate) fn in_turn(
        &self,
        payload: PublishReceipt,
        parts: Vec<PublishReceipt>,
        send: impl FnOnce() + Send + 'static,
    ) {
        let send = Box::new(send);
        self.with(|state| {
            state.held.push_back(Held {
                payload,
                parts,
                send,
            })
        });
        self.send_next();
    }

    fn send_next(&self) {
        while let Some(send) = self.with(|state| state.next(Instant::now())) {
            send();
        }
    }

    /// Reports what became of the message published under `receipt`.
    pub(crate) fn settle(&self, receipt: PublishReceipt, outcome: Outcome) {
        let _scope = self.scope.enter();
        let settled = self.with(|state| {
            let (payload, outcome) = state.settle(receipt, outcome)?;
            let unsent = state.unsent(&payload, outcome.as_ref().err());
            Some((payload, outcome, unsent))
        });
        self.send_next();
        let Some((receipt, outcome, unsent)) = settled else {
            return;
        };
        if let Err(reason) = &outcome {
            tracing::warn!("delivery_module failed a send: {reason}");
            if let Some(message) = unsent {
                emit_failed(&message, reason);
            }
        }
        // The receiver is the client's worker; if it has gone away the client is
        // being dropped, so a failed send is benign.
        let _ = self.tx.send(DeliveryReport {
            receipt,
            delivery_info: outcome.ok().flatten(),
        });
    }

    /// Names the chat message that `payloads` carry.
    fn name(&self, payloads: Vec<PublishReceipt>, message: MessageRef) {
        for payload in payloads {
            if let Some(reason) = self.with(|state| state.name(payload, message.clone())) {
                emit_failed(&message, &reason);
            }
        }
    }

    fn with<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
        f(&mut self.state.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

fn emit_failed(message: &MessageRef, reason: &str) {
    crate::emit_message_failed(&message.handle, &message.message_id, reason);
}

thread_local! {
    /// The receipts of what this thread published inside [`published_by`].
    static PUBLISHED: RefCell<Option<Vec<PublishReceipt>>> = const { RefCell::new(None) };
}

/// Runs `f`, and returns with its value the receipts of what it published on
/// this thread, which libchat does not hand back.
pub(crate) fn published_by<R>(f: impl FnOnce() -> R) -> (R, Vec<PublishReceipt>) {
    PUBLISHED.set(Some(Vec::new()));
    let value = f();
    (value, PUBLISHED.take().unwrap_or_default())
}

/// Notes a publish for [`published_by`].
pub(crate) fn note_published(receipt: &PublishReceipt) {
    PUBLISHED.with_borrow_mut(|published| {
        if let Some(published) = published {
            published.push(receipt.clone());
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossbeam_channel::Receiver;
    use logos_generic_chat::DeliveryMsgId;

    fn receipt(n: u8) -> PublishReceipt {
        PublishReceipt::from(vec![n])
    }

    fn info(bytes: &[u8]) -> Option<DeliveryInfo> {
        Some(DeliveryInfo {
            delivery_msg_id: DeliveryMsgId::from(bytes.to_vec()),
        })
    }

    fn reports() -> (Reports, Receiver<DeliveryReport>) {
        let (tx, rx) = crossbeam_channel::unbounded();
        (Reports::new(tx, Scope::Kept), rx)
    }

    fn heard(rx: &Receiver<DeliveryReport>) -> Vec<(PublishReceipt, Option<DeliveryInfo>)> {
        rx.try_iter()
            .map(|report| (report.receipt, report.delivery_info))
            .collect()
    }

    #[test]
    fn a_payload_in_parts_is_reported_once_every_part_is_out() {
        let (reports, rx) = reports();
        reports.in_turn(receipt(9), vec![receipt(1), receipt(2)], || ());

        reports.settle(receipt(2), Ok(info(b"b")));
        assert!(heard(&rx).is_empty());
        reports.settle(receipt(1), Ok(info(b"a")));
        assert_eq!(heard(&rx), [(receipt(9), info(b"ab"))]);
    }

    #[test]
    fn a_payload_in_parts_fails_once_with_its_first_failed_part() {
        let (reports, rx) = reports();
        let parts = vec![receipt(1), receipt(2), receipt(3)];
        reports.in_turn(receipt(9), parts, || ());

        reports.settle(receipt(1), Ok(info(b"a")));
        reports.settle(receipt(2), Err("no route".into()));
        reports.settle(receipt(3), Err("no route".into()));
        assert_eq!(heard(&rx), [(receipt(9), None)]);
    }

    #[test]
    fn what_follows_a_payload_in_parts_waits_until_it_is_out() {
        let (reports, _rx) = reports();
        let (sent_tx, sent) = crossbeam_channel::unbounded();
        let publish = |n: u8, parts: Vec<PublishReceipt>| {
            let sent_tx = sent_tx.clone();
            reports.in_turn(receipt(n), parts, move || sent_tx.send(n).unwrap());
        };
        let sent = || sent.try_iter().collect::<Vec<_>>();

        publish(1, vec![]);
        publish(2, vec![receipt(21), receipt(22)]);
        publish(3, vec![receipt(31), receipt(32)]);
        publish(4, vec![]);
        publish(5, vec![]);
        assert_eq!(sent(), [1, 2]);

        reports.settle(receipt(1), Ok(None));
        reports.settle(receipt(21), Ok(None));
        assert!(sent().is_empty());
        reports.settle(receipt(22), Ok(None));
        assert_eq!(sent(), [3]);
        reports.settle(receipt(32), Err("no route".into()));
        assert_eq!(sent(), [4, 5]);
    }

    #[test]
    fn a_payload_never_reported_holds_back_the_next_for_a_while_only() {
        let (reports, _rx) = reports();
        reports.in_turn(receipt(9), vec![receipt(1), receipt(2)], || ());
        reports.in_turn(receipt(8), vec![], || ());
        reports.with(|state| {
            let now = Instant::now();
            assert!(state.next(now).is_none());
            assert!(state.next(now + LONGEST_HOLD).is_some());
        });
    }

    #[test]
    fn a_failed_payload_names_its_chat_message() {
        let message = MessageRef {
            handle: "c".into(),
            message_id: "m".into(),
        };
        let reason = "no route".to_owned();

        let mut state = State::default();
        assert_eq!(state.name(receipt(1), message.clone()), None);
        assert_eq!(
            state.unsent(&receipt(1), Some(&reason)),
            Some(message.clone())
        );
        assert_eq!(state.name(receipt(2), message.clone()), None);
        assert_eq!(state.unsent(&receipt(2), None), None);

        // The outcome can come before the send that names the message returns.
        assert_eq!(state.unsent(&receipt(3), Some(&reason)), None);
        assert_eq!(state.unsent(&receipt(4), None), None);
        assert_eq!(
            state.name(receipt(3), message.clone()),
            Some(reason.clone())
        );
        assert_eq!(state.name(receipt(4), message), None);
        assert!(state.messages.is_empty());
    }

    #[test]
    fn only_what_the_call_published_is_noted() {
        note_published(&receipt(1));
        let (value, receipts) = published_by(|| {
            note_published(&receipt(2));
            7
        });
        note_published(&receipt(3));
        assert_eq!((value, receipts), (7, vec![receipt(2)]));
        assert!(published_by(|| ()).1.is_empty());
    }
}
