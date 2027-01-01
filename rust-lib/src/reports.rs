//! What became of each payload this module published, on its way to libchat.
//!
//! delivery_module answers for each message, and libchat wants one answer for
//! each payload, which can be several messages (see `mix_parts`). libchat then
//! says which chat message was sent or failed.
//!
//! What is published after a payload in parts waits until that payload is out.
//! Mixed messages overtake each other, and a payload that large is an invite or
//! a group change: a message that arrives before the invite to its conversation
//! finds no one listening, and is lost.
//!
//! An invite to a direct conversation that failed is kept here to go out again,
//! as libchat doesn't send one twice.

use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crossbeam_channel::Sender;
use logos_generic_chat::{AddressedEnvelope, DeliveryInfo, DeliveryReport, PublishReceipt};

use crate::mix_parts;
use crate::privacy::Scope;

/// What delivery_module reported of one message: the id it reached the network
/// under, where that is readable, or why it did not.
pub(crate) type Outcome = Result<Option<DeliveryInfo>, String>;

/// How long a payload in parts can hold back what follows it. delivery_module
/// gives up on a message after 15 seconds, so this only matters when it never
/// says what became of one.
const LONGEST_HOLD: Duration = Duration::from_secs(30);

/// How long after an invite failed it goes out again.
const INVITE_AGAIN_AFTER: Duration = Duration::from_secs(30);

#[derive(Clone, Debug)]
pub(crate) struct Reports {
    /// Where libchat learns each payload's outcome.
    tx: Sender<DeliveryReport>,
    state: Arc<Mutex<State>>,
    scope: Scope,
}

#[derive(Debug, Default)]
struct State {
    /// The payload each part belongs to, and the part's place in it.
    parts: HashMap<PublishReceipt, (PublishReceipt, usize)>,
    /// The payloads in parts that are under way.
    split: HashMap<PublishReceipt, Split>,
    /// Payloads that wait for those, in the order they were published.
    held: VecDeque<Held>,
    /// The invites that are under way.
    invites: HashMap<PublishReceipt, AddressedEnvelope>,
    /// Those that failed, with when.
    failed_invites: Vec<(Instant, AddressedEnvelope)>,
    /// The reason delivery_module gave for the last failure.
    last_failure: String,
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
            let invite = state.invites.remove(&payload);
            if let Err(reason) = &outcome {
                state.last_failure.clone_from(reason);
                let failed = invite.map(|invite| (Instant::now(), invite));
                state.failed_invites.extend(failed);
            }
            Some((payload, outcome))
        });
        self.send_next();
        let Some((receipt, outcome)) = settled else {
            return;
        };
        if let Err(reason) = &outcome {
            tracing::warn!("delivery_module failed a send: {reason}");
        }
        // The receiver is the client's worker; if it has gone away the client is
        // being dropped, so a failed send is benign.
        let _ = self.tx.send(DeliveryReport {
            receipt,
            delivery_info: outcome.ok().flatten(),
        });
    }

    /// The reason delivery_module gave for the last failure, which libchat does not
    /// pass on with the message that failed.
    pub(crate) fn last_failure(&self) -> String {
        self.with(|state| state.last_failure.clone())
    }

    /// Keeps `envelope`, published under `receipt`, to go out again should it fail,
    /// when the thread is [inviting].
    pub(crate) fn keep_invite(&self, receipt: &PublishReceipt, envelope: &AddressedEnvelope) {
        if INVITING.get() {
            self.with(|state| state.invites.insert(receipt.clone(), envelope.clone()));
        }
    }

    /// Keeps an invite that could not be published at all, to go out again.
    pub(crate) fn keep_failed_invite(&self, envelope: AddressedEnvelope) {
        self.with(|state| state.failed_invites.push((Instant::now(), envelope)));
    }

    /// The invites to send again at `now`.
    pub(crate) fn invites_due(&self, now: Instant) -> Vec<AddressedEnvelope> {
        self.with(|state| {
            let (due, later) = std::mem::take(&mut state.failed_invites)
                .into_iter()
                .partition(|(failed, _)| now.duration_since(*failed) >= INVITE_AGAIN_AFTER);
            state.failed_invites = later;
            due.into_iter().map(|(_, invite)| invite).collect()
        })
    }

    fn with<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
        f(&mut self.state.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

thread_local! {
    static INVITING: Cell<bool> = const { Cell::new(false) };
}

/// Runs `f`, which has libchat invite someone on this thread: what it publishes
/// goes out again until the network takes it.
pub(crate) fn inviting<R>(f: impl FnOnce() -> R) -> R {
    INVITING.set(true);
    let value = f();
    INVITING.set(false);
    value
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
    fn an_invite_that_failed_goes_out_again_until_it_is_sent() {
        let (reports, _rx) = reports();
        let envelope = AddressedEnvelope {
            delivery_address: "raya".into(),
            data: vec![7],
        };
        let publish = |n: u8| {
            reports.keep_invite(&receipt(n), &envelope);
            reports.in_turn(receipt(n), vec![], || ());
        };
        let due = |after| {
            let due = reports.invites_due(Instant::now() + after);
            due.into_iter().map(|e| e.data).collect::<Vec<_>>()
        };

        inviting(|| publish(1));
        publish(2);
        reports.settle(receipt(1), Err("no route".into()));
        reports.settle(receipt(2), Err("no route".into()));
        assert_eq!(reports.last_failure(), "no route");
        assert!(due(Duration::ZERO).is_empty());
        assert_eq!(due(INVITE_AGAIN_AFTER), [[7]]);

        inviting(|| publish(3));
        reports.settle(receipt(3), Ok(None));
        assert!(due(INVITE_AGAIN_AFTER).is_empty());
    }
}
