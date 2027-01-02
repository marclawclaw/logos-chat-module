//! Background workers bridging delivery_module and the libchat client.
//!
//! One bridge serves every account, and each account has an event consumer, which
//! runs alongside the client's own inbound worker:
//! * The bridge ([`run_bridge`]) drains delivery_module's events: `messageReceived`
//!   payloads, and those a fetch found in Store, are routed to the accounts on
//!   their topic (`routes`); `nodeStarted` and
//!   `connectionStateChanged` drive local `delivery_state`; `messagePropagated` and
//!   `messageError` for this module's sends are reported to the client that sent;
//!   and the subscription requests the cores made before delivery_module's node
//!   started are forwarded to it once the node has.
//! * The event consumer ([`Consumer`]) drains its client's `Event` stream and
//!   records each observation in the account's display history, emitting the
//!   matching plugin events. It lists a started conversation only once
//!   delivery_module has answered every subscription sent before it. It also hands
//!   the client what `catch_up` found, as it is the one that dates it.
//!
//! The delivery_module subscriptions are set up in `init` (before the node starts,
//! so the events emitted during start aren't missed) and the resulting
//! `EventSubscription`s are moved into the bridge.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{RecvTimeoutError, TryRecvError};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crossbeam_channel::Receiver;
use logos_generic_chat::{ConversationClass, Event};
use logos_rust_sdk::{EventData, EventSubscription};

use crate::accounts::ChatAccount;
use crate::actions::{
    record_conversation_rejoined, record_conversation_started, record_conversation_status_changed,
    record_members_changed, record_message_delivered, record_message_failed,
    record_message_received, record_message_sent, record_node_started, set_delivery_state,
};
use crate::catch_up::{Feed, Live};
use crate::delivery::{delivery_info, Held, Sent, Subscriber, Subscribes};
use crate::delivery_module::MessageReceivedEvent;
use crate::group;
use crate::module::{now_ms, with_node, with_node_mut, DeliveryStateKind};
use crate::persistence::ConversationKind;
use crate::privacy::Scope;
use crate::reports::{Outcome, Reports};
use crate::routes::{Inbox, Routes};
use crate::timer;

const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// How often an account looks for messages to let disappear.
const SWEEP_INTERVAL: Duration = Duration::from_secs(1);

/// What the bridge hears about sends: the message hash delivery_module returned
/// for each of this module's sends, with who to tell its outcome, and
/// delivery_module's `messagePropagated` and `messageError`, which every
/// subscriber gets for every module's sends.
pub(crate) struct SendEvents {
    pub(crate) accepted: Receiver<(String, Sent)>,
    pub(crate) propagated: EventSubscription,
    pub(crate) failed: EventSubscription,
}

/// What the bridge forwards to the accounts on `routes`: delivery_module's
/// `messageReceived`, and the messages a fetch found in Store.
pub(crate) struct ReceiveEvents {
    pub(crate) messages: EventSubscription,
    pub(crate) fetched: Receiver<MessageReceivedEvent>,
    pub(crate) routes: Routes,
    /// Where the bridge says whether the node hears.
    pub(crate) live: Live,
}

pub(crate) fn spawn_bridge(
    stop: Arc<AtomicBool>,
    receives: ReceiveEvents,
    node_started: EventSubscription,
    conn: Option<EventSubscription>,
    subscribe_rx: Receiver<(Subscriber, String)>,
    held: Held,
    sends: SendEvents,
) -> JoinHandle<()> {
    thread::Builder::new()
        .name("rust-chat-bridge".into())
        .spawn(move || {
            let _scope = Scope::Kept.enter();
            run_bridge(
                stop,
                receives,
                node_started,
                conn,
                subscribe_rx,
                &held,
                sends,
            );
            held.clear();
        })
        .expect("failed to spawn bridge thread")
}

/// What an account's event consumer runs on.
pub(crate) struct Consumer {
    pub(crate) account: Arc<ChatAccount>,
    pub(crate) events: Receiver<Event>,
    pub(crate) inbox: Arc<Inbox>,
    pub(crate) subscribes: Subscribes,
    pub(crate) reports: Reports,
    /// Set when a conversation starts, for the catch-up.
    pub(crate) has_new_address: Arc<AtomicBool>,
}

/// Starts the account's event consumer. `feeds` is what to hand to the client and
/// date, from its catch-up and its routes.
pub(crate) fn spawn_events(consumer: Consumer, feeds: Receiver<Feed>) -> JoinHandle<()> {
    thread::Builder::new()
        .name("rust-chat-events".into())
        .spawn(move || {
            let _scope = consumer.account.scope().enter();
            consumer.run(feeds)
        })
        .expect("failed to spawn events thread")
}

fn run_bridge(
    stop: Arc<AtomicBool>,
    receives: ReceiveEvents,
    node_started: EventSubscription,
    mut conn: Option<EventSubscription>,
    subscribe_rx: Receiver<(Subscriber, String)>,
    held: &Held,
    sends: SendEvents,
) {
    let ReceiveEvents {
        messages,
        fetched,
        routes,
        live,
    } = receives;
    let mut node_started = Some(node_started);
    let mut propagated = Some(sends.propagated);
    let mut failed = Some(sends.failed);
    let mut outcomes = SendOutcomes::default();
    let report = |settled: Option<(Sent, Outcome)>| {
        if let Some((sent, outcome)) = settled {
            sent.settle(outcome);
        }
    };
    while !stop.load(Ordering::Relaxed) {
        match messages.receiver().recv_timeout(POLL_INTERVAL) {
            Ok(evt) => forward_message(&evt, &routes),
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return,
        }
        while let Ok(msg) = fetched.try_recv() {
            routes.deliver(&msg);
        }

        drain(&mut node_started, |evt| {
            if let Some(started) =
                crate::delivery_module::DeliveryModuleClient::decode_node_started(evt)
            {
                with_node_mut(|n| record_node_started(n, started.success, &started.message));
            }
        });
        drain(&mut conn, |evt| {
            if let Some(state) =
                crate::delivery_module::DeliveryModuleClient::decode_connection_state_changed(evt)
            {
                handle_connection_state(&state.connection_status);
            }
        });

        while let Ok((message_hash, sent)) = sends.accepted.try_recv() {
            report(outcomes.accepted(message_hash, sent));
        }
        drain(&mut propagated, |evt| {
            let Some(propagated) =
                crate::delivery_module::DeliveryModuleClient::decode_message_propagated(evt)
            else {
                tracing::warn!("inbound: messagePropagated payload missing or malformed");
                return;
            };
            report(outcomes.propagated(propagated.message_hash));
        });
        drain(&mut failed, |evt| {
            let Some(failed) =
                crate::delivery_module::DeliveryModuleClient::decode_message_error(evt)
            else {
                tracing::warn!("inbound: messageError payload missing or malformed");
                return;
            };
            report(outcomes.failed(
                failed.message_hash,
                format!("{}: {}", failed.kind, failed.error),
            ));
        });

        forward_subscriptions(&subscribe_rx);
        // After the subscriptions, so that the answers are heard.
        held.release();
        // After the subscriptions, which a catch-up waits for.
        live.set(
            with_node(|n| n.delivery_state.started),
            with_node(|n| n.delivery_state.state == DeliveryStateKind::Online),
        );
    }
}

/// Hand each pending event of `sub` to `handle`. On Disconnected, drop the
/// subscription so we stop re-polling a dead one.
fn drain(sub: &mut Option<EventSubscription>, mut handle: impl FnMut(&EventData)) {
    let Some(events) = sub else {
        return;
    };
    let disconnected = loop {
        match events.receiver().try_recv() {
            Ok(evt) => handle(&evt),
            Err(TryRecvError::Empty) => break false,
            Err(TryRecvError::Disconnected) => break true,
        }
    };
    if disconnected {
        *sub = None;
    }
}

/// Decode a `messageReceived` event and hand its payload to the accounts on its
/// topic. Only chat topics pass: delivery_module's node serves every module that
/// loads it, and its `messageReceived` carries each topic any of them subscribed.
fn forward_message(evt: &EventData, routes: &Routes) {
    let Some(msg) = crate::delivery_module::DeliveryModuleClient::decode_message_received(evt)
    else {
        tracing::warn!("inbound: messageReceived payload missing or malformed");
        return;
    };
    if !msg.content_topic.starts_with(crate::delivery::TOPIC_PREFIX) {
        return;
    }
    routes.deliver(&msg);
}

/// An early outcome waits for one send's reply, so the queue needs room for what
/// every module's sends report in that time. delivery_module refuses a send while
/// 50 are in flight (logos-delivery's `MaxSendsInFlight`) and reports at most two
/// outcomes for each, `messagePropagated` and then `messageError`. Outcomes never
/// claimed, other modules' and the late failure of a propagated send, age out.
const UNCLAIMED_OUTCOMES: usize = 2 * 50;

/// What delivery_module reported for a send.
enum SendOutcome {
    /// It reached the network.
    Propagated,
    /// delivery_module gave up on it before it propagated, for this reason. A
    /// mixed send can fail after its exit published it.
    Failed(String),
}

impl SendOutcome {
    /// What became of the send of `message_hash`.
    fn outcome(self, message_hash: &str) -> Outcome {
        match self {
            SendOutcome::Propagated => Ok(delivery_info(message_hash)),
            SendOutcome::Failed(reason) => Err(reason),
        }
    }
}

/// Matches delivery_module's send outcomes to this module's sends, by message
/// hash. An outcome can arrive before the answer that names its message.
struct SendOutcomes<S> {
    /// This module's sends, neither propagated nor failed yet.
    pending: HashMap<String, S>,
    /// Outcomes of messages not known to be this module's, oldest first.
    unclaimed: VecDeque<(String, SendOutcome)>,
}

impl<S> Default for SendOutcomes<S> {
    fn default() -> Self {
        Self {
            pending: HashMap::new(),
            unclaimed: VecDeque::new(),
        }
    }
}

impl<S> SendOutcomes<S> {
    /// Record a send delivery_module accepted from this module as
    /// `message_hash`. Returns it with its outcome when that has already arrived.
    fn accepted(&mut self, message_hash: String, sent: S) -> Option<(S, Outcome)> {
        let Some(at) = self
            .unclaimed
            .iter()
            .position(|(hash, _)| *hash == message_hash)
        else {
            self.pending.insert(message_hash, sent);
            return None;
        };
        let (_, outcome) = self.unclaimed.remove(at)?;
        Some((sent, outcome.outcome(&message_hash)))
    }

    /// Record a message that reached the network. Returns this module's send with
    /// its outcome.
    fn propagated(&mut self, message_hash: String) -> Option<(S, Outcome)> {
        self.settle(message_hash, SendOutcome::Propagated)
    }

    /// Record a failed message. Returns this module's send, settled, if it had
    /// not propagated. delivery_module also fails a message that did, as
    /// `NotStored` once no store node confirms it, which by then is no longer
    /// pending.
    fn failed(&mut self, message_hash: String, reason: String) -> Option<(S, Outcome)> {
        self.settle(message_hash, SendOutcome::Failed(reason))
    }

    fn settle(&mut self, message_hash: String, outcome: SendOutcome) -> Option<(S, Outcome)> {
        let Some(sent) = self.pending.remove(&message_hash) else {
            self.hold(message_hash, outcome);
            return None;
        };
        Some((sent, outcome.outcome(&message_hash)))
    }

    fn hold(&mut self, message_hash: String, outcome: SendOutcome) {
        if self.unclaimed.len() == UNCLAIMED_OUTCOMES {
            self.unclaimed.pop_front();
        }
        self.unclaimed.push_back((message_hash, outcome));
    }
}

/// Forward the subscription requests the core made before delivery_module's node
/// started, once it has. `subscribe` rejects until then; a request made after
/// goes to delivery_module at once (`SdkPublisher::subscribe`).
fn forward_subscriptions(subscribe_rx: &Receiver<(Subscriber, String)>) {
    if !with_node(|n| n.delivery_state.started) {
        return;
    }
    while let Ok((subscriber, topic)) = subscribe_rx.try_recv() {
        subscriber.send_if_needed(&topic);
    }
}

impl Consumer {
    /// Drain the client's event stream until the client is dropped (the sender
    /// disconnects). Each event is recorded in the display history, which re-emits
    /// it to consumers over IPC. In between, messages go whose time is up.
    fn run(&self, mut feeds: Receiver<Feed>) {
        let clock = crossbeam_channel::tick(SWEEP_INTERVAL);
        loop {
            crossbeam_channel::select! {
                recv(self.events) -> event => match event {
                    Ok(event) => self.record(event, None),
                    Err(_) => return,
                },
                recv(feeds) -> feed => match feed {
                    Ok(feed) => if self.take_feed(feed).is_break() {
                        return;
                    },
                    Err(_) => feeds = crossbeam_channel::never(),
                },
                recv(clock) -> _ => timer::sweep(&self.account),
            }
        }
    }

    /// Records one event. `sent_ms` is when the message it is about was sent,
    /// where that is not about now.
    pub(crate) fn record(&self, event: Event, sent_ms: Option<u64>) {
        match event {
            Event::ConversationStarted { convo_id, class } => {
                // The core subscribed the conversation's topic before reporting it.
                // Listing it only once delivery_module has answered means a message
                // sent after the join reaches this node.
                self.subscribes.wait_answered();
                record_conversation_started(&self.account, &convo_id, kind_for_class(class));
                self.has_new_address.store(true, Ordering::SeqCst);
            }
            Event::MessageReceived {
                convo_id,
                content,
                sender,
                message_id,
                ..
            } => {
                // The client delivers only senders their account's log vouches for.
                record_message_received(
                    &self.account,
                    &convo_id,
                    &content,
                    &sender.account().to_string(),
                    &sender.signer().to_string(),
                    &message_id,
                    sent_ms.unwrap_or_else(now_ms),
                );
            }
            Event::ConversationMembersChanged { convo_id } => {
                record_members_changed(&self.account, &convo_id);
            }
            Event::MessageSent {
                convo_id,
                message_id,
            } => record_message_sent(&self.account, &convo_id, &message_id),
            Event::MessageFailed {
                convo_id,
                message_id,
                reason,
            } => {
                let reason = reason.unwrap_or_else(|| self.reports.last_failure());
                record_message_failed(&self.account, &convo_id, &message_id, &reason);
            }
            // The first comes from the peer's app by itself, the second with the
            // peer's next message.
            Event::MessageDelivered {
                convo_id,
                message_id,
            }
            | Event::MessageAcked {
                convo_id,
                message_id,
                ..
            } => {
                record_message_delivered(&self.account, &convo_id, &message_id);
            }
            Event::ConversationStatusChanged { convo_id, status } => {
                record_conversation_status_changed(&self.account, &convo_id, status);
            }
            Event::ConversationRejoined { convo_id } => {
                // Invited back, the core subscribed the conversation's topic again.
                self.subscribes.wait_answered();
                record_conversation_rejoined(&self.account, &convo_id);
                self.has_new_address.store(true, Ordering::SeqCst);
            }
            Event::ConversationDetailsChanged { convo_id }
            | Event::GroupChangeMade { convo_id, .. } => {
                group::record_changed(&self.account, &convo_id);
            }
            Event::GroupChangeFailed {
                convo_id,
                change,
                reason,
            } => group::record_change_failed(&self.account, &convo_id, &change, &reason),
            Event::InviteLost { convo_id, accounts } => {
                group::record_invite_lost(&self.account, &convo_id, &accounts);
            }
            Event::InboundError { message } => {
                tracing::warn!("inbound error: {message}");
            }
            // `Event` is `#[non_exhaustive]`; ignore variants added upstream.
            _ => {}
        }
    }
}

/// Map libchat's display class to the module's contract kind: the pairwise
/// shape (DirectV1) is `direct`, a group is `group`.
fn kind_for_class(class: ConversationClass) -> ConversationKind {
    match class {
        ConversationClass::Dm => ConversationKind::Direct,
        ConversationClass::Group => ConversationKind::Group,
    }
}

fn handle_connection_state(status: &str) {
    // delivery_module's `connectionStateChanged` carries only a status (its
    // second field is a timestamp, not a human detail), so detail stays empty.
    with_node_mut(|n| {
        if let Some(next) = connection_transition(n.delivery_state.started, status) {
            set_delivery_state(n, next, "");
        }
    });
}

/// The delivery state to move to for an upstream connectivity `status`, or
/// `None` to ignore the event. Until this init's bootstrap has `started` the
/// node, connectivity is ignored: delivery reports `Connected` mid-bootstrap,
/// ~tens of seconds before the transport can service a call, so readiness is
/// gated on the start handshake (see `actions::start_delivery_bootstrap`) — not
/// on this event. After a failed bootstrap it reports a node another consumer
/// started, which this module never joined. Once started, connectivity drives
/// online/offline for reconnect handling.
pub(crate) fn connection_transition(started: bool, status: &str) -> Option<DeliveryStateKind> {
    if !started {
        return None;
    }
    Some(map_connection_status(status))
}

/// `Disconnected` means a subscribed shard has no mesh peer, which happens for a
/// few seconds after a start. Unknown statuses map to `Error`
/// so a degraded state isn't silently reported as healthy.
pub(crate) fn map_connection_status(status: &str) -> DeliveryStateKind {
    match status {
        "Connected" | "PartiallyConnected" => DeliveryStateKind::Online,
        "Disconnected" => DeliveryStateKind::Offline,
        _ => DeliveryStateKind::Error,
    }
}

#[cfg(test)]
mod tests {
    use logos_generic_chat::DeliveryInfo;

    use super::*;

    use logos_generic_chat::{DeliveryMsgId, PublishReceipt};

    use crate::routes::Inbox;

    #[test]
    fn forwards_delivery_message_with_source_field() {
        let payload = b"chat invite";
        let event = EventData::new(
            "messageReceived",
            serde_json::json!([
                "0x0a0b",
                "/logos-chat/1/alice/proto",
                logos_rust_sdk::bytes::encode(payload),
                "live",
                42,
            ]),
        );
        let (tx, rx) = crossbeam_channel::unbounded();
        let routes = Routes::default();
        let alice = Inbox::new(tx, crossbeam_channel::unbounded().0, Scope::Kept);
        routes
            .join("/logos-chat/1/alice/proto", &alice, || Ok::<_, ()>(()))
            .unwrap();

        forward_message(&event, &routes);

        let inbound = rx.try_recv().unwrap();
        assert_eq!(inbound.data, payload);
        assert_eq!(inbound.delivery_info, Some(info(&[0x0a, 0x0b])));
    }

    fn receipt(n: u8) -> PublishReceipt {
        PublishReceipt::from(vec![n])
    }

    fn info(bytes: &[u8]) -> DeliveryInfo {
        DeliveryInfo {
            delivery_msg_id: DeliveryMsgId::from(bytes.to_vec()),
        }
    }

    /// A settled send, and the delivery id its client learns.
    fn names<S>(settled: Option<(S, Outcome)>) -> Option<(S, Option<DeliveryInfo>)> {
        settled.map(|(sent, outcome)| (sent, outcome.ok().flatten()))
    }

    #[test]
    fn a_propagated_send_reports_its_message_hash() {
        let mut outcomes = SendOutcomes::default();
        assert!(outcomes.accepted("0x0a".into(), receipt(1)).is_none());

        assert_eq!(
            names(outcomes.propagated("0x0a".into())),
            Some((receipt(1), Some(info(&[0x0a]))))
        );
        assert!(outcomes
            .failed("0x0a".into(), "NotStored: no store confirmation".into())
            .is_none());
    }

    #[test]
    fn a_failed_send_reports_no_delivery_id() {
        let mut outcomes = SendOutcomes::default();
        assert!(outcomes.accepted("0x0a".into(), receipt(1)).is_none());

        assert_eq!(
            names(outcomes.failed("0x0a".into(), "NotPropagated: no peers".into())),
            Some((receipt(1), None))
        );
        assert!(outcomes
            .failed("0x0a".into(), "NotPropagated: no peers".into())
            .is_none());
    }

    /// delivery_module emits its send events to every subscriber, whoever sent.
    #[test]
    fn another_modules_send_reports_nothing() {
        let mut outcomes = SendOutcomes::default();
        assert!(outcomes.accepted("0x0a".into(), receipt(1)).is_none());

        assert!(outcomes.propagated("0x0b".into()).is_none());
        assert!(outcomes
            .failed("0x0b".into(), "NotPropagated: no peers".into())
            .is_none());
    }

    #[test]
    fn an_outcome_that_arrives_before_its_message_hash_is_kept_for_it() {
        let mut outcomes = SendOutcomes::default();
        assert!(outcomes.propagated("0x0a".into()).is_none());
        assert!(outcomes
            .failed("0x0b".into(), "NotPropagated: no peers".into())
            .is_none());

        assert_eq!(
            names(outcomes.accepted("0x0b".into(), receipt(2))),
            Some((receipt(2), None))
        );
        assert_eq!(
            names(outcomes.accepted("0x0a".into(), receipt(1))),
            Some((receipt(1), Some(info(&[0x0a]))))
        );
    }

    /// Propagation precedes a failure for want of store confirmation, so the
    /// earlier outcome is the one a late message hash takes.
    #[test]
    fn a_late_message_hash_takes_its_first_outcome() {
        let mut outcomes = SendOutcomes::default();
        assert!(outcomes.propagated("0x0a".into()).is_none());
        assert!(outcomes
            .failed("0x0a".into(), "NotStored: no store confirmation".into())
            .is_none());

        assert_eq!(
            names(outcomes.accepted("0x0a".into(), receipt(1))),
            Some((receipt(1), Some(info(&[0x0a]))))
        );
    }

    #[test]
    fn the_oldest_unclaimed_outcome_is_forgotten_at_capacity() {
        let mut outcomes = SendOutcomes::default();
        for i in 0..=UNCLAIMED_OUTCOMES {
            assert!(outcomes.failed(i.to_string(), "no peers".into()).is_none());
        }

        assert!(outcomes.accepted("0".into(), receipt(0)).is_none());
        assert_eq!(
            names(outcomes.accepted("1".into(), receipt(1))),
            Some((receipt(1), None))
        );
    }

    #[test]
    fn connection_status_maps_each_upstream_variant() {
        assert_eq!(
            map_connection_status("Connected"),
            DeliveryStateKind::Online
        );
        assert_eq!(
            map_connection_status("PartiallyConnected"),
            DeliveryStateKind::Online
        );
        assert_eq!(
            map_connection_status("Disconnected"),
            DeliveryStateKind::Offline
        );
    }

    #[test]
    fn connection_status_unknown_maps_to_error() {
        assert_eq!(map_connection_status(""), DeliveryStateKind::Error);
        assert_eq!(
            map_connection_status("Reconnecting"),
            DeliveryStateKind::Error
        );
    }

    #[test]
    fn connectivity_ignored_until_started() {
        // Pre-startup, `Connected` fires mid-bootstrap and must NOT promote to
        // Online — readiness is gated on the start handshake. After a failed
        // bootstrap it is another consumer's node, and must not either.
        assert_eq!(connection_transition(false, "Connected"), None);
        assert_eq!(connection_transition(false, "Disconnected"), None);
    }

    #[test]
    fn connectivity_drives_state_once_started() {
        // After startup, connectivity drives online/offline for reconnect.
        assert_eq!(
            connection_transition(true, "Disconnected"),
            Some(DeliveryStateKind::Offline)
        );
        assert_eq!(
            connection_transition(true, "Connected"),
            Some(DeliveryStateKind::Online)
        );
    }

    #[test]
    fn class_maps_to_contract_kind() {
        assert_eq!(
            kind_for_class(ConversationClass::Dm),
            ConversationKind::Direct
        );
        assert_eq!(
            kind_for_class(ConversationClass::Group),
            ConversationKind::Group
        );
    }
}
