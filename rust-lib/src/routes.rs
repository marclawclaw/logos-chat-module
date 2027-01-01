//! Which account each delivery topic belongs to.
//!
//! The accounts share delivery_module's node, which reports every message it
//! receives to this module as a whole. An account gets what arrives on the
//! topics its client subscribed to, as it would running alone: no account sees
//! another's traffic, or logs its failure to read it. A topic two accounts share
//! is subscribed once, and stays subscribed while either needs it.
//!
//! delivery_module does not report what its own node sent, so what one account
//! sends is handed to the others on the topic here. Without that, two accounts in
//! one group would miss each other's messages.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

use crossbeam_channel::Sender;
use logos_generic_chat::InboundPayload;

use crate::catch_up::Feed;
use crate::delivery::{SOURCE_FETCH, SOURCE_HISTORY};
use crate::delivery_module::MessageReceivedEvent;
use crate::mix_parts::Joiner;
use crate::privacy::Scope;

/// One account's side of the routes.
#[derive(Debug)]
pub(crate) struct Inbox {
    /// The client's inbound channel.
    tx: Sender<InboundPayload>,
    /// Where what was recovered goes, for the account's event consumer to date.
    feeds: Sender<Feed>,
    /// What came for it. Per account, since one can fetch from Store what
    /// another already received live.
    arrived: Mutex<Arrived>,
    scope: Scope,
}

#[derive(Debug, Default)]
struct Arrived {
    seen: SeenMessages,
    /// The payloads some of whose parts are still to come.
    joiner: Joiner,
    /// The messages that wait for older ones to be fetched, while they do.
    held: Option<Vec<MessageReceivedEvent>>,
    /// How many payloads went into `tx`.
    pushed: usize,
}

impl Inbox {
    pub(crate) fn new(tx: Sender<InboundPayload>, feeds: Sender<Feed>, scope: Scope) -> Arc<Self> {
        Arc::new(Self {
            tx,
            feeds,
            arrived: Mutex::default(),
            scope,
        })
    }

    /// Hand a message that arrives to the client. It waits while the account
    /// [holds](Self::hold), and one that is not live goes by way of the feeds.
    fn take(&self, msg: &MessageReceivedEvent) {
        let _scope = self.scope.enter();
        let mut arrived = self.lock();
        if let Some(held) = &mut arrived.held {
            held.push(msg.clone());
            return;
        }
        if matches!(msg.source.as_str(), SOURCE_HISTORY | SOURCE_FETCH) {
            // The receiver is the event consumer; see `push`.
            let _ = self.feeds.send(Feed::Recovered(msg.clone()));
            return;
        }
        self.push(&mut arrived, msg);
    }

    /// Push a message's payload to the client's inbound channel, once per hash. One
    /// that comes in parts is pushed with its last part.
    fn push(&self, arrived: &mut Arrived, msg: &MessageReceivedEvent) -> bool {
        if !arrived.seen.first_sighting(&msg.message_hash) {
            tracing::debug!(
                "inbound: dropped a repeat of {} ({})",
                msg.message_hash,
                msg.source
            );
            return false;
        }
        let payload = arrived.joiner.take(InboundPayload {
            data: msg.payload.clone(),
            delivery_info: crate::delivery::delivery_info(&msg.message_hash),
        });
        let Some(payload) = payload else {
            return false;
        };
        // The receiver is the client's worker; if it has gone away the client is being
        // dropped and its routes are about to go, so a failed send is benign.
        let _ = self.tx.send(payload);
        arrived.pushed += 1;
        true
    }

    /// Push a recovered message past those that wait. Returns its place, for
    /// [`Self::passed`], unless there is nothing for the client to read.
    pub(crate) fn feed(&self, msg: &MessageReceivedEvent) -> Option<usize> {
        let mut arrived = self.lock();
        self.push(&mut arrived, msg)
            .then(|| self.push_mark(&mut arrived))
    }

    /// The place, for [`Self::passed`], of what was pushed so far.
    pub(crate) fn mark(&self) -> usize {
        self.push_mark(&mut self.lock())
    }

    /// An empty payload means nothing to the client, which takes it once it has
    /// reported every event of the one before.
    fn push_mark(&self, arrived: &mut Arrived) -> usize {
        let _ = self.tx.send(InboundPayload {
            data: Vec::new(),
            delivery_info: None,
        });
        arrived.pushed += 1;
        arrived.pushed
    }

    /// Whether the client has reported every event of what was pushed before
    /// `place`.
    pub(crate) fn passed(&self, place: usize) -> bool {
        let arrived = self.lock();
        arrived.pushed - self.tx.len() >= place
    }

    /// Let what arrives wait from here on, until [`Self::release`] finds nothing.
    pub(crate) fn hold(&self) {
        self.lock().held.get_or_insert_default();
    }

    pub(crate) fn is_holding(&self) -> bool {
        self.lock().held.is_some()
    }

    /// The messages that waited. `None` once there are none, and then no more wait.
    pub(crate) fn release(&self) -> Option<Vec<MessageReceivedEvent>> {
        let mut arrived = self.lock();
        let held = arrived.held.as_mut()?;
        if held.is_empty() {
            arrived.held = None;
            return None;
        }
        Some(std::mem::take(held))
    }

    fn lock(&self) -> MutexGuard<'_, Arrived> {
        self.arrived.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// The accounts on each topic.
#[derive(Debug, Clone, Default)]
pub(crate) struct Routes {
    topics: Arc<Mutex<HashMap<String, Topic>>>,
    /// Topics delivery_module refused to subscribe since an account last asked.
    /// Apart from `topics`, because a refusal can arrive within the call that
    /// asked, which [`Self::join`] makes holding those.
    refused: Arc<Mutex<HashSet<String>>>,
}

#[derive(Debug, Default)]
struct Topic {
    inboxes: Vec<Arc<Inbox>>,
    /// Asked of delivery_module.
    subscribed: bool,
}

impl Routes {
    /// Route `topic` to `inbox`, calling `subscribe` unless the topic is
    /// subscribed already. It runs under the routes' lock, so that it and a
    /// [`Self::leave`]'s unsubscribe go out in the order the routes changed.
    pub(crate) fn join<E>(
        &self,
        topic: &str,
        inbox: &Arc<Inbox>,
        subscribe: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), E> {
        let mut topics = self.lock();
        let entry = topics.entry(topic.to_owned()).or_default();
        if !entry.inboxes.iter().any(|held| Arc::ptr_eq(held, inbox)) {
            entry.inboxes.push(inbox.clone());
        }
        if !self.lock_refused().remove(topic) && entry.subscribed {
            return Ok(());
        }
        subscribe()?;
        entry.subscribed = true;
        Ok(())
    }

    /// Route none of the topics `is_left` picks to `inbox` any more, calling
    /// `unsubscribe` with each that no other account needs.
    pub(crate) fn leave(
        &self,
        inbox: &Arc<Inbox>,
        is_left: impl Fn(&str) -> bool,
        unsubscribe: impl Fn(&str),
    ) {
        self.lock().retain(|topic, entry| {
            if !is_left(topic) {
                return true;
            }
            entry.inboxes.retain(|held| !Arc::ptr_eq(held, inbox));
            let needed = !entry.inboxes.is_empty();
            if !needed {
                unsubscribe(topic);
            }
            needed
        });
    }

    /// delivery_module refused to subscribe `topic`, so the next account to ask
    /// for it asks again.
    pub(crate) fn refused(&self, topic: &str) {
        self.lock_refused().insert(topic.to_owned());
    }

    /// Whether an account needs `topic`.
    pub(crate) fn needed(&self, topic: &str) -> bool {
        self.lock().contains_key(topic)
    }

    /// Hand `msg` to each account on its topic.
    pub(crate) fn deliver(&self, msg: &MessageReceivedEvent) {
        if let Some(entry) = self.lock().get(&msg.content_topic) {
            for inbox in &entry.inboxes {
                inbox.take(msg);
            }
        }
    }

    /// Hand `msg`, which the account at `sender` sent, to the others on its topic.
    /// One that also gets it from delivery_module takes it once.
    pub(crate) fn deliver_from(&self, sender: &Arc<Inbox>, msg: &MessageReceivedEvent) {
        if let Some(entry) = self.lock().get(&msg.content_topic) {
            for inbox in &entry.inboxes {
                if !Arc::ptr_eq(inbox, sender) {
                    inbox.take(msg);
                }
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, Topic>> {
        self.topics.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn lock_refused(&self) -> MutexGuard<'_, HashSet<String>> {
        self.refused.lock().unwrap_or_else(|e| e.into_inner())
    }
}

const SEEN_CAPACITY: usize = 10_000;

/// Recently forwarded message hashes. delivery_module re-delivers a message
/// after its own few-minute dedupe window, e.g. on Store catch-up.
#[derive(Debug, Default)]
struct SeenMessages {
    hashes: HashSet<String>,
    order: VecDeque<String>,
}

impl SeenMessages {
    fn first_sighting(&mut self, hash: &str) -> bool {
        if self.hashes.contains(hash) {
            return false;
        }
        if self.order.len() == SEEN_CAPACITY {
            if let Some(oldest) = self.order.pop_front() {
                self.hashes.remove(&oldest);
            }
        }
        self.hashes.insert(hash.to_owned());
        self.order.push_back(hash.to_owned());
        true
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use crossbeam_channel::Receiver;
    use logos_generic_chat::{DeliveryInfo, DeliveryMsgId};

    use super::*;

    fn inbox() -> (Arc<Inbox>, Receiver<InboundPayload>) {
        let (tx, rx) = crossbeam_channel::unbounded();
        (
            Inbox::new(tx, crossbeam_channel::unbounded().0, Scope::Kept),
            rx,
        )
    }

    fn message(hash: &str, topic: &str) -> MessageReceivedEvent {
        MessageReceivedEvent {
            message_hash: hash.into(),
            content_topic: topic.into(),
            payload: b"hi".to_vec(),
            source: "live".into(),
            timestamp: 42,
        }
    }

    /// Joins `topic`, and whether that asked delivery_module for it.
    fn join(routes: &Routes, topic: &str, inbox: &Arc<Inbox>) -> bool {
        let mut asked = false;
        routes
            .join(topic, inbox, || {
                asked = true;
                Ok::<_, ()>(())
            })
            .unwrap();
        asked
    }

    /// Leaves, and the topics that unsubscribed.
    fn leave(routes: &Routes, inbox: &Arc<Inbox>) -> Vec<String> {
        let left = RefCell::new(Vec::new());
        routes.leave(
            inbox,
            |_| true,
            |topic| left.borrow_mut().push(topic.to_owned()),
        );
        let mut left = left.into_inner();
        left.sort();
        left
    }

    #[test]
    fn an_account_gets_only_what_arrives_on_its_topics() {
        let routes = Routes::default();
        let ((saro, saro_rx), (raya, raya_rx)) = (inbox(), inbox());
        join(&routes, "saro", &saro);
        join(&routes, "raya", &raya);

        routes.deliver(&message("0x0a0b", "saro"));
        routes.deliver(&message("0x0c", "elsewhere"));

        let inbound = saro_rx.try_recv().unwrap();
        assert_eq!(inbound.data, b"hi");
        assert_eq!(
            inbound.delivery_info,
            Some(DeliveryInfo {
                delivery_msg_id: DeliveryMsgId::from(vec![0x0a, 0x0b]),
            })
        );
        assert!(saro_rx.try_recv().is_err());
        assert!(raya_rx.try_recv().is_err());
    }

    #[test]
    fn a_topic_two_accounts_share_stays_subscribed_until_both_left() {
        let routes = Routes::default();
        let ((saro, _saro_rx), (raya, raya_rx)) = (inbox(), inbox());

        assert!(join(&routes, "group", &saro));
        assert!(!join(&routes, "group", &raya), "subscribed once");
        join(&routes, "saro", &saro);

        assert_eq!(leave(&routes, &saro), ["saro"]);
        routes.deliver(&message("0x0a", "group"));
        assert!(raya_rx.try_recv().is_ok());
        assert!(routes.needed("group"));

        assert_eq!(leave(&routes, &raya), ["group"]);
        assert!(!routes.needed("group"));
        assert!(join(&routes, "group", &saro), "subscribed anew");
    }

    #[test]
    fn a_refused_subscription_is_asked_for_again() {
        let routes = Routes::default();
        let (saro, _rx) = inbox();

        routes
            .join("group", &saro, || {
                routes.refused("group");
                Ok::<_, ()>(())
            })
            .unwrap();

        assert!(join(&routes, "group", &saro));
        assert!(!join(&routes, "group", &saro));
    }

    /// As when one account fetches from Store what another received live.
    #[test]
    fn each_account_takes_a_message_once() {
        let routes = Routes::default();
        let ((saro, saro_rx), (raya, raya_rx)) = (inbox(), inbox());
        join(&routes, "group", &saro);
        routes.deliver(&message("0x0a", "group"));

        join(&routes, "group", &raya);
        routes.deliver(&message("0x0a", "group"));

        assert_eq!(saro_rx.try_iter().count(), 1);
        assert_eq!(raya_rx.try_iter().count(), 1);
    }

    #[test]
    fn what_one_account_sends_reaches_the_others_once() {
        let routes = Routes::default();
        let ((saro, saro_rx), (raya, raya_rx)) = (inbox(), inbox());
        join(&routes, "group", &saro);
        join(&routes, "group", &raya);

        routes.deliver_from(&saro, &message("0x0a", "group"));
        assert!(saro_rx.try_recv().is_err());
        // Should delivery_module report it after all.
        routes.deliver(&message("0x0a", "group"));

        assert_eq!(raya_rx.try_iter().count(), 1);
    }

    #[test]
    fn the_oldest_hash_is_forgotten_at_capacity() {
        let mut seen = SeenMessages::default();
        for i in 0..SEEN_CAPACITY {
            assert!(seen.first_sighting(&i.to_string()));
        }

        assert!(seen.first_sighting("one more"));
        assert!(seen.first_sighting("0"));
        assert!(!seen.first_sighting(&(SEEN_CAPACITY - 1).to_string()));
    }
}
