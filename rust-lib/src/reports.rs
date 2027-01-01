//! What became of each payload this module published, on its way to libchat and
//! to the caller.
//!
//! delivery_module answers for each message. libchat wants one answer for each
//! payload, which can be several messages (see `mix_parts`), and the caller
//! wants to know which of its chat messages was not sent.

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use crossbeam_channel::Sender;
use logos_generic_chat::{DeliveryInfo, DeliveryReport, PublishReceipt};

use crate::mix_parts;

/// What delivery_module reported of one message: the id it reached the network
/// under, where that is readable, or why it did not.
pub(crate) type Outcome = Result<Option<DeliveryInfo>, String>;

/// How many outcomes are kept for a chat message not named yet. It is named
/// right after its send returns, so only the sends of that moment count.
const UNNAMED_OUTCOMES: usize = 200;

#[derive(Clone, Debug)]
pub(crate) struct Reports {
    /// Where libchat learns each payload's outcome.
    tx: Sender<DeliveryReport>,
    state: Arc<Mutex<State>>,
}

#[derive(Debug, Default)]
struct State {
    /// The payload each part belongs to, and the part's place in it.
    parts: HashMap<PublishReceipt, (PublishReceipt, usize)>,
    /// The ids learned so far of each payload in parts.
    split: HashMap<PublishReceipt, Vec<Option<Option<DeliveryInfo>>>>,
    /// The chat message each unsettled payload carries.
    messages: HashMap<PublishReceipt, MessageRef>,
    /// Settled payloads no chat message was named for, oldest first, with the
    /// reason of a failure.
    unnamed: VecDeque<(PublishReceipt, Option<String>)>,
}

/// A chat message this installation sent.
#[derive(Clone, Debug, PartialEq, Eq)]
struct MessageRef {
    convo_id: String,
    message_id: String,
}

impl State {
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
        let ids = self.split.get_mut(&payload)?;
        let outcome = match outcome {
            Ok(id) => {
                ids[place] = Some(id);
                if ids.iter().any(Option::is_none) {
                    return None;
                }
                let ids = self.split.remove(&payload)?;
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
    pub(crate) fn new(tx: Sender<DeliveryReport>) -> Self {
        Self {
            tx,
            state: Arc::default(),
        }
    }

    /// Takes `parts` as the messages that carry `payload`, in order.
    pub(crate) fn split(&self, payload: &PublishReceipt, parts: &[PublishReceipt]) {
        self.with(|state| {
            state.split.insert(payload.clone(), vec![None; parts.len()]);
            for (place, part) in parts.iter().enumerate() {
                state.parts.insert(part.clone(), (payload.clone(), place));
            }
        });
    }

    /// Reports what became of the message published under `receipt`.
    pub(crate) fn settle(&self, receipt: PublishReceipt, outcome: Outcome) {
        let settled = self.with(|state| {
            let (payload, outcome) = state.settle(receipt, outcome)?;
            let unsent = state.unsent(&payload, outcome.as_ref().err());
            Some((payload, outcome, unsent))
        });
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

    /// Names the chat message that `payloads` carry, so the caller hears when
    /// one of them fails, or has failed already.
    pub(crate) fn name(&self, payloads: Vec<PublishReceipt>, convo_id: &str, message_id: &str) {
        let message = MessageRef {
            convo_id: convo_id.to_owned(),
            message_id: message_id.to_owned(),
        };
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
    crate::emit_message_failed(&message.convo_id, &message.message_id, reason);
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
        (Reports::new(tx), rx)
    }

    fn heard(rx: &Receiver<DeliveryReport>) -> Vec<(PublishReceipt, Option<DeliveryInfo>)> {
        rx.try_iter()
            .map(|report| (report.receipt, report.delivery_info))
            .collect()
    }

    #[test]
    fn a_payload_in_parts_is_reported_once_every_part_is_out() {
        let (reports, rx) = reports();
        reports.split(&receipt(9), &[receipt(1), receipt(2)]);

        reports.settle(receipt(2), Ok(info(b"b")));
        assert!(heard(&rx).is_empty());
        reports.settle(receipt(1), Ok(info(b"a")));
        assert_eq!(heard(&rx), [(receipt(9), info(b"ab"))]);
    }

    #[test]
    fn a_payload_in_parts_fails_once_with_its_first_failed_part() {
        let (reports, rx) = reports();
        reports.split(&receipt(9), &[receipt(1), receipt(2), receipt(3)]);

        reports.settle(receipt(1), Ok(info(b"a")));
        reports.settle(receipt(2), Err("no route".into()));
        reports.settle(receipt(3), Err("no route".into()));
        assert_eq!(heard(&rx), [(receipt(9), None)]);
    }

    #[test]
    fn a_failed_payload_names_its_chat_message() {
        let message = MessageRef {
            convo_id: "c".into(),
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
