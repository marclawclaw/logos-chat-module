//! `Transport` impl bridging the client's delivery boundary to delivery_module.
//! Each account's client has its own, over the one [`Node`].
//!
//! `publish` forwards each outbound envelope to delivery_module; `subscribe` sends
//! the core's interest in a delivery address to delivery_module, queued until the
//! node has started (see `inbound.rs`); `inbound` hands the client the channel the
//! module feeds with received payloads, and `delivery_reports` the one it feeds
//! with the ids of published payloads. `fetch_messages` looks payloads up by hash
//! on the Store nodes delivery_module names, and hands what it finds to the bridge.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Instant;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use crossbeam_channel::{Receiver, Sender};
use logos_generic_chat::{
    AddressedEnvelope, DeliveryInfo, DeliveryMsgId, DeliveryReport, DeliveryService,
    InboundPayload, PublishReceipt, PublishedId, Transport,
};
use logos_rust_sdk::LogosError;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::anonymity;
use crate::delivery_module::{DeliveryModuleClient, MessageReceivedEvent};
use crate::mix_parts;
use crate::module::{with_node, DeliveryStateKind};
use crate::privacy::Scope;
use crate::reports::{inviting, Outcome, Reports};
use crate::routes::{Inbox, Routes};

/// `MessageReceivedEvent::source` of a message delivery_module fetched from Store
/// for a gap it noticed.
pub(crate) const SOURCE_HISTORY: &str = "history";
/// And of two this module makes up: a message it asked Store for, and one that an
/// account of this module sent.
pub(crate) const SOURCE_FETCH: &str = "fetch";
pub(crate) const SOURCE_LOCAL: &str = "local";

/// The single home for chat's content-topic scheme. Both the outbound topic
/// ([`content_topic_for`]) and the inbound prefix filter (`inbound.rs`) derive
/// from it, so the wire scheme lives in exactly one place.
pub(crate) const TOPIC_PREFIX: &str = "/logos-chat/1/";

pub(crate) fn content_topic_for(delivery_address: &str) -> String {
    format!("{TOPIC_PREFIX}{delivery_address}/proto")
}

/// A delivery_module `result` as delivery_module decided it: the returned value
/// on success, its reason otherwise.
///
/// The generated client's `Ok` says only that the call arrived; delivery_module's
/// own verdict is the `{success, value, error}` envelope it carries.
///
/// TODO: drop once the generated client maps a failed `result` to `Err`
/// (logos-co/logos-rust-sdk#63).
pub(crate) fn delivery_outcome(res: Result<Value, LogosError>) -> Result<Value, String> {
    let mut envelope = res.map_err(|e| e.to_string())?;
    match envelope.get("success").and_then(Value::as_bool) {
        Some(true) => Ok(envelope
            .get_mut("value")
            .map(Value::take)
            .unwrap_or_default()),
        Some(false) => Err(envelope
            .get("error")
            .and_then(Value::as_str)
            .filter(|reason| !reason.is_empty())
            .unwrap_or("no reason given")
            .to_owned()),
        None => Err(format!("not a result envelope: {envelope}")),
    }
}

/// What delivery_module answers a call, which [`delivery_outcome`] reads.
pub(crate) type Answer = Box<dyn FnOnce(Result<Value, LogosError>) + Send>;

/// The node the accounts share, as their transports call it. `answer` is called
/// once, later and on another thread.
pub(crate) trait Node: std::fmt::Debug + Send + Sync {
    fn send(&self, topic: &str, payload: &[u8], answer: Answer);
    fn subscribe(&self, topic: &str, answer: Answer);
    fn unsubscribe(&self, topic: &str, answer: Answer);
    /// delivery_module's `getNodeInfo`.
    fn info(&self, id: &str, answer: Answer);
    /// Asks the Store node at the multiaddr `store_node`.
    fn store_query(&self, query: &str, store_node: &str, answer: Answer);
}

/// delivery_module's node. It keeps its client of delivery_module, as making one
/// waits for the main thread to come back to its event loop. A chat client's
/// worker publishes while it holds its core, which `init` waits for on the main
/// thread, so a worker that had to make one would never get it.
pub(crate) struct DeliveryModuleNode(DeliveryModuleClient);

impl DeliveryModuleNode {
    /// Called on the main thread, before any worker that publishes runs.
    pub(crate) fn connect() -> Self {
        Self(DeliveryModuleClient::new())
    }
}

impl std::fmt::Debug for DeliveryModuleNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DeliveryModuleNode")
    }
}

impl Node for DeliveryModuleNode {
    fn send(&self, topic: &str, payload: &[u8], answer: Answer) {
        self.0.send_async(topic, payload, answer);
    }

    fn subscribe(&self, topic: &str, answer: Answer) {
        self.0.subscribe_async(topic, answer);
    }

    fn unsubscribe(&self, topic: &str, answer: Answer) {
        self.0.unsubscribe_async(topic, answer);
    }

    fn info(&self, id: &str, answer: Answer) {
        self.0.get_node_info_async(id, answer);
    }

    fn store_query(&self, query: &str, store_node: &str, answer: Answer) {
        self.0
            .store_query_async(query, store_node, FETCH_TIMEOUT_MS, answer);
    }
}

/// The delivery id of the payload delivery_module's 0x-hex `message_hash`
/// names: the hash's bytes, as libchat's own delivery adapter reads it, so the
/// ids agree across clients.
pub(crate) fn delivery_info(message_hash: &str) -> Option<DeliveryInfo> {
    let bytes = message_hash
        .strip_prefix("0x")
        .and_then(|hex| hex::decode(hex).ok());
    if bytes.is_none() {
        tracing::warn!("delivery_module reported an unreadable message hash: {message_hash}");
    }
    bytes.map(|bytes| DeliveryInfo {
        delivery_msg_id: DeliveryMsgId::from(bytes),
    })
}

/// What the accounts publish before the node has started, which delivery_module
/// would refuse. A client sends what it still has to as soon as it is built, and
/// libchat doesn't send everything twice. The bridge lets it out, in order.
///
/// Empty again once the node has started, or could not.
#[derive(Clone, Default)]
pub(crate) struct Held(Arc<Mutex<Sends>>);

type Sends = VecDeque<Box<dyn FnOnce() + Send>>;

impl Held {
    /// Calls `send`, at once unless the node is still starting.
    fn when_started(&self, send: impl FnOnce() + Send + 'static) {
        self.send_or_hold(is_starting, send);
    }

    /// Lets out what was held, unless the node is still starting.
    pub(crate) fn release(&self) {
        self.release_unless(is_starting);
    }

    fn send_or_hold(&self, starting: impl Fn() -> bool, send: impl FnOnce() + Send + 'static) {
        let mut held = self.lock();
        if held.is_empty() && !starting() {
            drop(held);
            send();
        } else {
            held.push_back(Box::new(send));
        }
    }

    fn release_unless(&self, starting: impl Fn() -> bool) {
        while !starting() {
            let Some(send) = self.lock().pop_front() else {
                return;
            };
            send();
        }
    }

    /// Drops what was held, when nothing will let it out any more.
    pub(crate) fn clear(&self) {
        let held = std::mem::take(&mut *self.lock());
        drop(held);
    }

    fn lock(&self) -> MutexGuard<'_, Sends> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl std::fmt::Debug for Held {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Held").field(&self.lock().len()).finish()
    }
}

fn is_starting() -> bool {
    with_node(|n| n.delivery_state.state == DeliveryStateKind::Initialising)
}

/// Carries each direction of the client's delivery boundary: the outbound
/// [`SdkPublisher`], plus the inbound payload stream and the delivery reports
/// the client's worker drains.
#[derive(Debug)]
pub(crate) struct SdkDelivery {
    /// Handed to the client once via [`Transport::inbound`]. The module feeds the
    /// matching sender from delivery_module's `messageReceived` events.
    inbound_rx: Option<Receiver<InboundPayload>>,
    /// Handed to the client once via [`Transport::delivery_reports`]. The module
    /// feeds the matching sender from what delivery_module reports of each send.
    reports_rx: Option<Receiver<DeliveryReport>>,
    publisher: SdkPublisher,
}

impl SdkDelivery {
    pub(crate) fn new(
        inbound_rx: Receiver<InboundPayload>,
        reports_rx: Receiver<DeliveryReport>,
        publisher: SdkPublisher,
    ) -> Self {
        Self {
            inbound_rx: Some(inbound_rx),
            reports_rx: Some(reports_rx),
            publisher,
        }
    }

    /// A handle on the outbound half alone, for a consumer that publishes over
    /// the same delivery node but never reads the inbound stream.
    pub(crate) fn publisher(&self) -> SdkPublisher {
        self.publisher.clone()
    }
}

impl DeliveryService for SdkDelivery {
    type Error = String;

    fn publish(&mut self, envelope: AddressedEnvelope) -> Result<PublishedId, String> {
        self.publisher.publish(envelope)
    }

    fn subscribe(&mut self, delivery_address: &str) -> Result<(), String> {
        self.publisher.subscribe(delivery_address)
    }

    fn unsubscribe(&mut self, delivery_address: &str) -> Result<(), String> {
        self.publisher.unsubscribe(delivery_address)
    }

    fn fetch_messages(
        &mut self,
        delivery_address: &str,
        delivery_msg_ids: &[DeliveryMsgId],
    ) -> Result<(), String> {
        self.publisher
            .fetch_messages(delivery_address, delivery_msg_ids)
    }
}

impl Transport for SdkDelivery {
    fn inbound(&mut self) -> Receiver<InboundPayload> {
        self.inbound_rx
            .take()
            .expect("SdkDelivery::inbound called more than once")
    }

    fn delivery_reports(&mut self) -> Receiver<DeliveryReport> {
        self.reports_rx
            .take()
            .expect("SdkDelivery::delivery_reports called more than once")
    }
}

/// The outbound half of the delivery boundary. Clonable, so a consumer that only
/// publishes holds its own handle without a second claim on the inbound stream.
#[derive(Clone, Debug)]
pub(crate) struct SdkPublisher {
    /// Sends the core's subscriptions.
    pub(crate) subscriber: Subscriber,
    /// Subscription requests the core makes before the node has started, drained
    /// by the inbound worker once it has.
    pub(crate) subscribe_tx: Sender<(Subscriber, String)>,
    /// What the client's inbound channel gets, for the routes to fill.
    pub(crate) inbox: Arc<Inbox>,
    /// The message hash delivery_module returned for each send, for the inbound
    /// worker to match against what delivery_module reports of the send later.
    pub(crate) accepted_tx: Sender<(String, Sent)>,
    /// Where what became of this account's sends is reported.
    pub(crate) reports: Reports,
    /// Where the messages a fetch finds go, for the bridge to forward.
    pub(crate) fetched_tx: Sender<MessageReceivedEvent>,
    /// What waits for the node to start.
    pub(crate) held: Held,
    /// Numbers the receipts `publish` returns.
    pub(crate) sends: Arc<AtomicU64>,
    /// The addresses the core unsubscribed since [`Self::take_dropped`].
    pub(crate) dropped: Arc<Mutex<Vec<String>>>,
}

impl SdkPublisher {
    /// Routes nothing to the account any more, and unsubscribes the topics no
    /// other account needs.
    pub(crate) fn leave(&self) {
        let Subscriber { routes, .. } = &self.subscriber;
        routes.leave(&self.inbox, |_| true, |topic| self.subscriber.stop(topic));
    }

    /// The addresses the core unsubscribed since the last call. What they get later,
    /// if it subscribes them again, the account doesn't hear until then.
    pub(crate) fn take_dropped(&self) -> Vec<String> {
        std::mem::take(&mut self.lock_dropped())
    }

    fn lock_dropped(&self) -> MutexGuard<'_, Vec<String>> {
        self.dropped.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Publishes the invites that failed a while ago again.
    pub(crate) fn invite_again(&self) {
        for envelope in self.reports.invites_due(Instant::now()) {
            let kept = envelope.clone();
            if let Err(e) = inviting(|| self.clone().publish(envelope)) {
                tracing::warn!("sending an invite again failed: {e}");
                self.reports.keep_failed_invite(kept);
            }
        }
    }

    fn next_receipt(&self) -> PublishReceipt {
        PublishReceipt::from(
            self.sends
                .fetch_add(1, Ordering::Relaxed)
                .to_be_bytes()
                .to_vec(),
        )
    }

    /// Hands `payload` to delivery_module as one message, whose outcome is
    /// reported under `receipt`, and to the other accounts on `topic`. Where
    /// nothing may leave openly, or to another network, the node is asked first if
    /// it is still the one known to see to that.
    fn send(&self, topic: &str, payload: Vec<u8>, receipt: PublishReceipt) {
        if !anonymity::asks_node() {
            self.send_now(topic, payload, receipt);
            return;
        }
        let (publisher, topic) = (self.clone(), topic.to_owned());
        self.subscriber.node.info(
            "PeerId",
            Box::new(move |res| {
                let checked = delivery_outcome(res).and_then(|id| match id.as_str() {
                    Some(id) => anonymity::check_node(id),
                    None => Err(format!("PeerId is not text: {id}")),
                });
                match checked {
                    Ok(()) => publisher.send_now(&topic, payload, receipt),
                    Err(e) => publisher.reports.settle(receipt, Err(e)),
                }
            }),
        );
    }

    fn send_now(&self, topic: &str, payload: Vec<u8>, receipt: PublishReceipt) {
        let accepted_tx = self.accepted_tx.clone();
        let (routes, inbox) = (self.subscriber.routes.clone(), self.inbox.clone());
        let sent = Sent {
            receipt,
            reports: self.reports.clone(),
        };
        let mut message = MessageReceivedEvent {
            message_hash: String::new(),
            content_topic: topic.to_owned(),
            payload,
            source: SOURCE_LOCAL.to_owned(),
            timestamp: 0,
        };
        let payload = message.payload.clone();
        self.subscriber.node.send(
            topic,
            &payload,
            Box::new(move |res| {
                let refused = match delivery_outcome(res) {
                    Ok(Value::String(message_hash)) => {
                        message.message_hash.clone_from(&message_hash);
                        routes.deliver_from(&inbox, &message);
                        if accepted_tx.send((message_hash, sent.clone())).is_ok() {
                            return;
                        }
                        // The bridge has stopped, so nothing else will report the send.
                        "delivery_module accepted a send nothing will report".to_owned()
                    }
                    Ok(other) => format!("delivery_module.send returned no message hash: {other}"),
                    Err(e) => e,
                };
                sent.settle(Err(refused));
            }),
        );
    }

    /// Publishes `envelope` under `receipt`. Every send of the chat core ends
    /// here, the ones of its own accord too, so this is where none can leave
    /// openly against the caller's setting.
    fn publish_as(
        &self,
        receipt: &PublishReceipt,
        envelope: AddressedEnvelope,
    ) -> Result<(), String> {
        anonymity::check()?;
        // Topic derived from the recipient's delivery address; send_async base64url-
        // encodes the envelope onto the lp_* wire.
        let topic = content_topic_for(&envelope.delivery_address);
        // Fire-and-forget: the synchronous `send` would block the dispatch thread on
        // delivery's accept handshake, so hand off async and return a receipt. What
        // becomes of the payload is reported under it: its id once delivery_module
        // reports the message hash the callback receives as propagated, or none
        // when the send fails.
        let messages = if anonymity::mix_only() {
            mix_parts::split(envelope.data)?
        } else {
            vec![envelope.data]
        };
        let parts: Vec<_> = match messages.len() {
            1 => Vec::new(),
            several => (0..several).map(|_| self.next_receipt()).collect(),
        };
        let receipts = match parts.as_slice() {
            [] => vec![receipt.clone()],
            parts => parts.to_vec(),
        };
        let (publisher, receipt) = (self.clone(), receipt.clone());
        self.held.when_started(move || {
            let reports = publisher.reports.clone();
            reports.in_turn(receipt, parts, move || {
                for (message, receipt) in messages.into_iter().zip(receipts) {
                    publisher.send(&topic, message, receipt);
                }
            });
        });
        Ok(())
    }
}

/// A payload `publish` handed to delivery_module, for reporting to the account
/// that sent it.
#[derive(Clone, Debug)]
pub(crate) struct Sent {
    /// What `publish` returned for it.
    receipt: PublishReceipt,
    reports: Reports,
}

impl Sent {
    /// Reports what became of it.
    pub(crate) fn settle(self, outcome: Outcome) {
        self.reports.settle(self.receipt, outcome);
    }
}

/// Subscribes one account's topics with the node, and counts them in
/// [`Subscribes`] until it answers.
#[derive(Clone, Debug)]
pub(crate) struct Subscriber {
    pub(crate) node: Arc<dyn Node>,
    pub(crate) routes: Routes,
    pub(crate) subscribes: Subscribes,
    pub(crate) scope: Scope,
}

impl Subscriber {
    /// Unsubscribes `topic` with delivery_module.
    fn stop(&self, topic: &str) {
        let scope = self.scope;
        self.node.unsubscribe(
            topic,
            Box::new(move |res| {
                if let Err(e) = delivery_outcome(res) {
                    let _scope = scope.enter();
                    tracing::warn!("delivery_module.unsubscribe failed: {e}");
                }
            }),
        );
    }

    /// Subscribes `topic` with delivery_module, unless no account needs it any
    /// more.
    pub(crate) fn send_if_needed(&self, topic: &str) {
        if self.routes.needed(topic) {
            self.send(topic);
        }
    }

    fn send(&self, topic: &str) {
        self.subscribes.sent();
        let this = self.clone();
        let asked = topic.to_owned();
        self.node.subscribe(
            topic,
            Box::new(move |res| {
                if let Err(e) = delivery_outcome(res) {
                    let _scope = this.scope.enter();
                    tracing::error!("delivery_module.subscribe failed: {e}");
                    this.routes.refused(&asked);
                }
                this.subscribes.answered();
            }),
        );
    }
}

/// The subscriptions sent to delivery_module that it has not answered yet, by
/// any account. An event consumer lists a conversation the core reports started
/// only once this is empty (`inbound::run_events`), so the conversation's topic
/// is live by then, also when another account subscribed it.
///
/// A clone waits for the same subscriptions and closes with this one;
/// [`Self::for_account`] closes on its own.
#[derive(Clone, Debug, Default)]
pub(crate) struct Subscribes {
    unanswered: Arc<(Mutex<usize>, Condvar)>,
    closed: Arc<AtomicBool>,
}

impl Subscribes {
    /// A handle on the same subscriptions, for an account to close.
    pub(crate) fn for_account(&self) -> Self {
        Self {
            unanswered: self.unanswered.clone(),
            closed: Arc::default(),
        }
    }

    /// Returns once delivery_module has answered every subscription sent so far,
    /// or once [`Self::close`] is called.
    pub(crate) fn wait_answered(&self) {
        let (unanswered, changed) = &*self.unanswered;
        let unanswered = unanswered.lock().unwrap_or_else(|e| e.into_inner());
        let _unanswered = changed
            .wait_while(unanswered, |n| {
                *n > 0 && !self.closed.load(Ordering::SeqCst)
            })
            .unwrap_or_else(|e| e.into_inner());
    }

    /// Ends every wait for good. Ending an account calls it before joining its
    /// event consumer: delivery_module answers on the thread that blocks.
    pub(crate) fn close(&self) {
        self.update(|_| self.closed.store(true, Ordering::SeqCst));
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    fn sent(&self) {
        self.update(|n| *n += 1);
    }

    fn answered(&self) {
        self.update(|n| *n = n.saturating_sub(1));
    }

    fn update(&self, change: impl FnOnce(&mut usize)) {
        let (unanswered, changed) = &*self.unanswered;
        change(&mut unanswered.lock().unwrap_or_else(|e| e.into_inner()));
        changed.notify_all();
    }
}

impl DeliveryService for SdkPublisher {
    type Error = String;

    fn publish(&mut self, envelope: AddressedEnvelope) -> Result<PublishedId, String> {
        let receipt = self.next_receipt();
        self.reports.keep_invite(&receipt, &envelope);
        self.publish_as(&receipt, envelope)?;
        Ok(PublishedId::Pending(receipt))
    }

    fn subscribe(&mut self, delivery_address: &str) -> Result<(), String> {
        let topic = content_topic_for(delivery_address);
        let started = with_node(|n| n.delivery_state.started);
        self.subscriber.routes.join(&topic, &self.inbox, || {
            // delivery_module refuses a subscribe until its node has started, and the
            // core subscribes its inbound addresses at construction, before the node
            // exists. Those wait for the inbound worker (`inbound::forward_subscriptions`).
            if !started {
                return self
                    .subscribe_tx
                    .send((self.subscriber.clone(), topic.clone()))
                    .map_err(|e| e.to_string());
            }
            // The core subscribes a conversation it joins before it reports it, so a
            // subscribe sent now is counted before the conversation is listed.
            self.subscriber.send(&topic);
            Ok(())
        })
    }

    fn unsubscribe(&mut self, delivery_address: &str) -> Result<(), String> {
        let topic = content_topic_for(delivery_address);
        let Subscriber { routes, .. } = &self.subscriber;
        routes.leave(
            &self.inbox,
            |held| held == topic,
            |topic| self.subscriber.stop(topic),
        );
        self.lock_dropped().push(delivery_address.to_owned());
        Ok(())
    }

    fn fetch_messages(
        &mut self,
        _: &str,
        delivery_msg_ids: &[DeliveryMsgId],
    ) -> Result<(), String> {
        // A store query without hashes matches every message.
        if delivery_msg_ids.is_empty() {
            return Ok(());
        }
        let fetch = Fetch {
            query: store_query(delivery_msg_ids),
            fetched_tx: self.fetched_tx.clone(),
            node: self.subscriber.node.clone(),
            scope: self.subscriber.scope,
        };
        self.subscriber.node.info(
            "StoreNodes",
            Box::new(move |res| {
                let _scope = fetch.scope.enter();
                match delivery_outcome(res).and_then(|nodes| store_nodes(&nodes)) {
                    Ok(nodes) => fetch.ask(nodes),
                    Err(e) => tracing::warn!("fetch: delivery_module named no Store node: {e}"),
                }
            }),
        );
        Ok(())
    }
}

/// How long one Store node gets to answer, as libchat's own delivery adapter
/// gives it.
const FETCH_TIMEOUT_MS: i64 = 10_000;

/// A by-hash Store lookup of the payloads libchat is missing.
struct Fetch {
    query: Value,
    fetched_tx: Sender<MessageReceivedEvent>,
    node: Arc<dyn Node>,
    /// The account's that is missing them.
    scope: Scope,
}

impl Fetch {
    /// Asks the first of `nodes`, and the next once it fails. A page with a cursor
    /// sends the query for the next page to the same node.
    fn ask(mut self, mut nodes: VecDeque<String>) {
        let Some(store_node) = nodes.front().cloned() else {
            tracing::warn!("fetch: no Store node answered");
            return;
        };
        let query = self.query.to_string();
        let node = self.node.clone();
        node.store_query(
            &query,
            &store_node,
            Box::new(move |res| {
                let _scope = self.scope.enter();
                match delivery_outcome(res).and_then(|page| store_page(&page)) {
                    Ok(page) => {
                        for message in page
                            .messages
                            .into_iter()
                            .filter_map(StoredMessage::received)
                        {
                            // The receiver is the bridge; if it has gone away the module
                            // is stopping, so a lost fetch is benign.
                            let _ = self.fetched_tx.send(message);
                        }
                        if let Some(cursor) = page.pagination_cursor {
                            self.query["paginationCursor"] = cursor.into();
                            self.ask(nodes);
                        }
                    }
                    Err(e) => {
                        if let Some(failed) = nodes.pop_front() {
                            tracing::warn!("fetch: Store node {failed} failed: {e}");
                        }
                        self.ask(nodes);
                    }
                }
            }),
        );
    }
}

/// The `storeQuery` JSON that returns the messages `ids` name, with their data.
fn store_query(ids: &[DeliveryMsgId]) -> Value {
    // The id of a payload published in parts is the hashes of all of them.
    let hashes: Vec<String> = ids
        .iter()
        .flat_map(|id| id.as_bytes().chunks(mix_parts::DELIVERY_ID_LEN))
        .map(|hash| format!("0x{}", hex::encode(hash)))
        .collect();
    // logos-delivery requires the request id and the paging direction; it fills in
    // an empty request id itself.
    json!({
        "requestId": "",
        "includeData": true,
        "paginationForward": false,
        "messageHashes": hashes,
    })
}

/// The multiaddrs delivery_module's `StoreNodes` node info lists, as JSON text.
pub(crate) fn store_nodes(value: &Value) -> Result<VecDeque<String>, String> {
    let text = value
        .as_str()
        .ok_or_else(|| format!("StoreNodes is not text: {value}"))?;
    serde_json::from_str(text).map_err(|e| format!("StoreNodes is not a list of multiaddrs: {e}"))
}

/// One page of a `storeQuery` answer, as JSON text.
pub(crate) fn store_page(value: &Value) -> Result<StorePage, String> {
    let text = value
        .as_str()
        .ok_or_else(|| format!("storeQuery's answer is not text: {value}"))?;
    serde_json::from_str(text).map_err(|e| format!("storeQuery's answer is unreadable: {e}"))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StorePage {
    pub(crate) messages: Vec<StoredMessage>,
    /// Set while more pages follow.
    pub(crate) pagination_cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StoredMessage {
    message_hash: String,
    message: Option<StoredPayload>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredPayload {
    content_topic: String,
    /// Standard base64.
    payload: String,
    #[serde(default)]
    timestamp: i64,
}

impl StoredMessage {
    /// The message as the bridge takes a received one.
    pub(crate) fn received(self) -> Option<MessageReceivedEvent> {
        let Some(message) = self.message else {
            tracing::warn!(
                "fetch: Store returned {} without its data",
                self.message_hash
            );
            return None;
        };
        let payload = STANDARD
            .decode(&message.payload)
            .map_err(|e| tracing::warn!("fetch: unreadable payload of {}: {e}", self.message_hash))
            .ok()?;
        Some(MessageReceivedEvent {
            message_hash: self.message_hash,
            content_topic: message.content_topic,
            payload,
            source: SOURCE_FETCH.to_owned(),
            timestamp: message.timestamp,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use serde_json::json;

    fn result(success: bool, value: Value, error: Value) -> Result<Value, LogosError> {
        Ok(json!({ "success": success, "value": value, "error": error }))
    }

    /// Whether `subscribes.wait_answered()` returns within `within`, waited for
    /// on another thread.
    fn wait_ends(subscribes: &Subscribes, within: Duration) -> bool {
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let waiting = subscribes.clone();
        std::thread::spawn(move || {
            waiting.wait_answered();
            let _ = done_tx.send(());
        });
        done_rx.recv_timeout(within).is_ok()
    }

    #[test]
    fn what_is_published_while_the_node_starts_goes_out_in_order_once_it_has() {
        let (held, sent) = (Held::default(), Arc::new(Mutex::new(Vec::new())));
        let publish = |n: u8, starting: bool| {
            let sent = sent.clone();
            held.send_or_hold(move || starting, move || sent.lock().unwrap().push(n));
        };
        let sent_by_now = || sent.lock().unwrap().clone();

        publish(1, true);
        held.release_unless(|| true);
        // The node has started, but nobody let out the first one yet.
        publish(2, false);
        assert!(sent_by_now().is_empty());
        held.release_unless(|| false);
        publish(3, false);
        assert_eq!(sent_by_now(), [1, 2, 3]);

        publish(4, true);
        held.clear();
        held.release_unless(|| false);
        assert_eq!(sent_by_now(), [1, 2, 3]);
    }

    #[test]
    fn a_wait_ends_once_every_subscribe_is_answered() {
        let subscribes = Subscribes::default();
        subscribes.sent();
        subscribes.sent();
        subscribes.answered();
        assert!(!wait_ends(&subscribes, Duration::from_millis(100)));
        subscribes.answered();
        assert!(wait_ends(&subscribes, Duration::from_secs(5)));
    }

    #[test]
    fn close_ends_a_wait_on_an_unanswered_subscribe() {
        let subscribes = Subscribes::default();
        subscribes.sent();
        subscribes.close();
        assert!(wait_ends(&subscribes, Duration::from_secs(5)));
    }

    #[test]
    fn an_account_that_closes_ends_its_own_waits_only() {
        let subscribes = Subscribes::default();
        let (saro, raya) = (subscribes.for_account(), subscribes.for_account());
        saro.sent();
        saro.close();

        assert!(wait_ends(&saro, Duration::from_secs(5)));
        assert!(!wait_ends(&raya, Duration::from_millis(100)));
        saro.answered();
        assert!(wait_ends(&raya, Duration::from_secs(5)));
    }

    #[test]
    fn a_message_hash_names_its_bytes() {
        assert_eq!(
            delivery_info("0x0a0bff"),
            Some(DeliveryInfo {
                delivery_msg_id: DeliveryMsgId::from(vec![0x0a, 0x0b, 0xff]),
            })
        );
    }

    #[test]
    fn an_unreadable_message_hash_names_nothing() {
        assert_eq!(delivery_info("0a0bff"), None);
        assert_eq!(delivery_info("0xzz"), None);
    }

    #[test]
    fn a_successful_result_yields_its_value() {
        assert_eq!(
            delivery_outcome(result(true, json!("enr:-abc"), Value::Null)),
            Ok(json!("enr:-abc"))
        );
    }

    /// The call arrived and delivery_module said no, which the generated client
    /// alone reports as `Ok`.
    #[test]
    fn a_refused_call_fails_with_delivery_modules_reason() {
        assert_eq!(
            delivery_outcome(result(false, Value::Null, json!("Context not initialized"))),
            Err("Context not initialized".to_owned())
        );
    }

    #[test]
    fn a_refusal_without_a_reason_still_fails() {
        for error in [Value::Null, json!("")] {
            assert_eq!(
                delivery_outcome(result(false, Value::Null, error)),
                Err("no reason given".to_owned())
            );
        }
    }

    #[test]
    fn a_call_that_never_arrived_keeps_its_error() {
        let failed = delivery_outcome(Err(LogosError::Other("no such module".into())));
        assert!(failed.unwrap_err().contains("no such module"));
    }

    #[test]
    fn a_value_with_no_envelope_fails() {
        assert!(delivery_outcome(Ok(json!(true))).is_err());
    }

    #[test]
    fn a_fetch_asks_for_the_data_of_each_hash() {
        let ids = [
            DeliveryMsgId::from(vec![0x0a, 0x0b]),
            DeliveryMsgId::from(vec![0xff]),
        ];
        assert_eq!(
            store_query(&ids),
            json!({
                "requestId": "",
                "includeData": true,
                "paginationForward": false,
                "messageHashes": ["0x0a0b", "0xff"],
            })
        );
    }

    #[test]
    fn a_fetch_asks_for_every_part_of_a_payload() {
        let (a, b) = ([0x0a; 32], [0x0b; 32]);
        let query = store_query(&[DeliveryMsgId::from([a, b].concat())]);
        assert_eq!(
            query["messageHashes"],
            json!([
                format!("0x{}", "0a".repeat(32)),
                format!("0x{}", "0b".repeat(32))
            ])
        );
    }

    #[test]
    fn store_nodes_lists_each_multiaddr_in_order() {
        let listed = json!(r#"["/dns4/a/tcp/30303/p2p/16A","/dns4/b/tcp/30303/p2p/16B"]"#);
        assert_eq!(
            store_nodes(&listed),
            Ok(VecDeque::from([
                "/dns4/a/tcp/30303/p2p/16A".to_owned(),
                "/dns4/b/tcp/30303/p2p/16B".to_owned(),
            ]))
        );
        assert!(store_nodes(&json!(["/dns4/a/tcp/30303/p2p/16A"])).is_err());
    }

    #[test]
    fn a_stored_message_reads_as_a_received_one() {
        let answer = json!({
            "requestId": "r", "statusCode": 200, "statusDesc": "OK",
            "messages": [
                {"messageHash": "0x0a0b", "pubsubTopic": "/waku/2/rs/1/0", "message": {
                    "payload": STANDARD.encode(b"hi"), "contentTopic": "/logos-chat/1/a/proto",
                    "version": 0, "timestamp": 42, "ephemeral": false}},
                {"messageHash": "0x0c0d"},
            ],
            "paginationCursor": "0x0c0d",
        });
        let page = store_page(&Value::String(answer.to_string())).unwrap();
        assert_eq!(page.pagination_cursor.as_deref(), Some("0x0c0d"));
        let received: Vec<_> = page
            .messages
            .into_iter()
            .filter_map(StoredMessage::received)
            .collect();
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].message_hash, "0x0a0b");
        assert_eq!(received[0].content_topic, "/logos-chat/1/a/proto");
        assert_eq!(received[0].payload, b"hi");
        assert_eq!(received[0].timestamp, 42);
    }

    #[test]
    fn a_last_page_has_no_cursor() {
        let answer =
            json!({"requestId": "", "statusCode": 200, "statusDesc": "OK", "messages": []});
        let page = store_page(&Value::String(answer.to_string())).unwrap();
        assert!(page.messages.is_empty());
        assert_eq!(page.pagination_cursor, None);
    }
}
