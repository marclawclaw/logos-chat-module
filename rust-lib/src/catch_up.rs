//! What was published for an account while it wasn't listening.
//!
//! Each account has a thread that asks the Store nodes for it ([`CatchUp`]): once
//! the delivery node has started, when it is back online, and for the address of
//! each conversation that starts. `chat.db` keeps until when the account
//! listened, and only a round that got every answer moves that on, so what one
//! start could not fetch the next one asks for again.
//!
//! What it finds goes to the account's event consumer as a [`Feed`], which hands
//! it to the client one message at a time, oldest first. Live messages wait for
//! that ([`Inbox::hold`]): a ratchet that has moved on for a later message can't
//! read one that is far behind.

use std::cell::Cell;
use std::collections::{HashSet, VecDeque};
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender};
use serde_json::{json, Value};

use crate::accounts::ChatAccount;
use crate::delivery::{
    content_topic_for, delivery_outcome, store_nodes, store_page, Answer, SdkPublisher,
    StoredMessage,
};
use crate::delivery_module::MessageReceivedEvent;
use crate::devices::Watch;
use crate::inbound::Consumer;
use crate::module::now_ms;
use crate::persistence;

/// How far before the time it listened until an account asks. Covers the senders'
/// clocks, which date the messages, and the saves of that time.
const OVERLAP_MS: u64 = 5 * 60 * 1000;

/// How far back an account asks at most. Logos' Store nodes keep less.
const LONGEST_GAP_MS: u64 = 30 * 24 * 60 * 60 * 1000;

/// The longest range and the most topics a Store node answers one query for.
const QUERY_RANGE_MS: u64 = 24 * 60 * 60 * 1000;
const QUERY_TOPICS: usize = 10;

/// How long live messages wait for the older ones at most.
const LONGEST_HOLD: Duration = Duration::from_secs(90);

const RETRY_AFTER: Duration = Duration::from_secs(60);
/// How often a listening account saves that it is.
const SAVE_EVERY: Duration = Duration::from_secs(60);
const POLL_INTERVAL: Duration = Duration::from_millis(100);
/// How long delivery_module gets to answer, which it gives a Store node less of.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(20);

/// Whether the node hears what is published. Set by the bridge, which also
/// forwards the subscriptions made before the node started.
#[derive(Clone, Debug, Default)]
pub(crate) struct Live(Arc<Mutex<Liveness>>);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Liveness {
    /// How many times the node began to hear, 0 before it started.
    began: u64,
    online: bool,
}

impl Live {
    /// The node, which has `started`, is or isn't `online`. Before the mix
    /// network is ready it hears without being online.
    pub(crate) fn set(&self, started: bool, online: bool) {
        let mut live = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if started && (live.began == 0 || (online && !live.online)) {
            live.began += 1;
        }
        live.online = online;
    }

    fn get(&self) -> Liveness {
        *self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Messages for an account's event consumer to hand to the client, each dated by
/// its sender.
#[derive(Debug)]
pub(crate) enum Feed {
    /// Found in Store, in the order to take them. Answers once they are recorded.
    Found(Vec<MessageReceivedEvent>, Sender<()>),
    /// One that delivery_module or libchat's own fetch recovered.
    Recovered(MessageReceivedEvent),
    /// The live ones that waited, and wait no longer.
    Held,
}

impl Consumer {
    /// Hands what `feed` holds to the client, and records what comes of it. Breaks
    /// once the client is gone.
    pub(crate) fn take_feed(&self, feed: Feed) -> ControlFlow<()> {
        match feed {
            Feed::Found(messages, recorded) => {
                messages.iter().try_for_each(|m| self.take_one(m))?;
                let _ = recorded.send(());
            }
            Feed::Recovered(message) => self.take_one(&message)?,
            Feed::Held => {
                while let Some(held) = self.inbox.release() {
                    held.iter().try_for_each(|m| self.take_one(m))?;
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn take_one(&self, message: &MessageReceivedEvent) -> ControlFlow<()> {
        // What the client was given before is about now.
        self.record_until(self.inbox.mark(), None)?;
        match self.inbox.feed(message) {
            Some(place) => self.record_until(place, sent_at(message.timestamp)),
            None => ControlFlow::Continue(()),
        }
    }

    /// Records the events of what the client was given up to `place`, as sent at
    /// `sent_ms`.
    fn record_until(&self, place: usize, sent_ms: Option<u64>) -> ControlFlow<()> {
        while !self.inbox.passed(place) {
            match self.events.recv_timeout(Duration::from_millis(1)) {
                Ok(event) => self.record(event, sent_ms),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return ControlFlow::Break(()),
            }
        }
        for event in self.events.try_iter() {
            self.record(event, sent_ms);
        }
        ControlFlow::Continue(())
    }
}

/// The time in a message's `timestamp`, in nanoseconds, as milliseconds. `None`
/// when it has none. Its sender wrote it, so one in the future is now.
fn sent_at(timestamp: i64) -> Option<u64> {
    let ms = u64::try_from(timestamp).ok()? / 1_000_000;
    (ms > 0).then(|| ms.min(now_ms()))
}

/// Asks the Store nodes for what one account missed.
pub(crate) struct CatchUp {
    pub(crate) account: Arc<ChatAccount>,
    /// The account's, whose subscriptions are closed once it ends.
    pub(crate) publisher: SdkPublisher,
    pub(crate) live: Live,
    pub(crate) feeds: Sender<Feed>,
    /// Set by the event consumer: a conversation started, or an invite back came,
    /// so its address is new.
    pub(crate) has_new_address: Arc<AtomicBool>,
}

/// What a round has asked for.
#[derive(Default)]
struct Asked {
    addresses: HashSet<String>,
    since_ms: u64,
    /// When the round ended.
    ended: Option<Instant>,
}

impl CatchUp {
    pub(crate) fn spawn(self) -> JoinHandle<()> {
        thread::Builder::new()
            .name("rust-chat-catchup".into())
            .spawn(move || {
                let _scope = self.account.scope().enter();
                self.run();
            })
            .expect("failed to spawn catch-up thread")
    }

    fn run(&self) {
        // The first start of all: nothing was sent to the account before.
        if matches!(self.listened_until(), Ok(None)) {
            self.save(now_ms());
        }
        let holding = Cell::new(None);
        let mut asked = Asked::default();
        let mut caught_up_at = 0;
        let mut retry_at = None;
        let mut saved_at = Instant::now();
        let mut last_failure = String::new();
        let mut watch = Watch::default();
        while !self.publisher.subscriber.subscribes.is_closed() {
            let live = self.live.get();
            let now = Instant::now();
            let may_ask = retry_at.is_none_or(|at| now >= at);
            if live.began > caught_up_at && may_ask {
                if caught_up_at > 0 {
                    self.publisher.inbox.hold();
                }
                if self.publisher.inbox.is_holding() {
                    holding.set(Some(now + LONGEST_HOLD));
                }
                self.publisher.subscriber.subscribes.wait_answered();
                match self.round(&holding, &mut asked) {
                    Ok(()) => {
                        (caught_up_at, retry_at) = (live.began, None);
                        saved_at = Instant::now();
                    }
                    Err(_) if self.publisher.subscriber.subscribes.is_closed() => return,
                    Err(e) => {
                        if e != last_failure {
                            tracing::warn!("catch-up: {e}; what came meanwhile is asked for later");
                            last_failure = e;
                        }
                        retry_at = Some(Instant::now() + RETRY_AFTER);
                    }
                }
                self.let_go(&holding);
            } else if caught_up_at > 0
                && may_ask
                && self.has_new_address.swap(false, Ordering::SeqCst)
            {
                retry_at = None;
                if let Err(e) = self.newcomers(&mut asked) {
                    tracing::warn!("catch-up: {e}; a new conversation is asked for later");
                    self.has_new_address.store(true, Ordering::SeqCst);
                    retry_at = Some(Instant::now() + RETRY_AFTER);
                }
            }
            if live.online && live.began == caught_up_at && saved_at.elapsed() >= SAVE_EVERY {
                self.save(now_ms());
                saved_at = Instant::now();
            }
            if live.online {
                self.publisher.invite_again();
                // A temporary account runs nowhere else.
                if self.account.home.dir().is_some() {
                    watch.look(&self.account);
                }
            }
            thread::sleep(POLL_INTERVAL);
        }
        let live = self.live.get();
        if live.online && live.began == caught_up_at {
            self.save(now_ms());
        }
    }

    /// Fetches what every address got since the account last listened, those of
    /// conversations that this starts included.
    fn round(&self, holding: &Cell<Option<Instant>>, asked: &mut Asked) -> Result<(), String> {
        let began_ms = now_ms();
        let since_ms = self
            .listened_until()?
            .unwrap_or(began_ms)
            .saturating_sub(OVERLAP_MS)
            .max(began_ms.saturating_sub(LONGEST_GAP_MS));
        *asked = Asked {
            since_ms,
            ..Asked::default()
        };
        let mut nodes = self.store_nodes(holding)?;
        let mut found = 0;
        loop {
            let addresses = self.new_addresses(asked)?;
            if addresses.is_empty() {
                break;
            }
            found += self.fetch(&addresses, since_ms, &mut nodes, holding)?;
            asked.addresses.extend(addresses);
        }
        asked.ended = Some(Instant::now());
        tracing::info!("catch-up: {found} messages since {since_ms}");
        self.save(began_ms);
        Ok(())
    }

    /// Fetches what came on the addresses of conversations that started since.
    fn newcomers(&self, asked: &mut Asked) -> Result<(), String> {
        let addresses = self.new_addresses(asked)?;
        if addresses.is_empty() {
            return Ok(());
        }
        // An invite the round found can be read after it ended.
        let round_just_ended = asked
            .ended
            .is_some_and(|at| at.elapsed() < Duration::from_secs(120));
        let since_ms = match round_just_ended {
            true => asked.since_ms,
            false => now_ms().saturating_sub(OVERLAP_MS),
        };
        let no_hold = Cell::new(None);
        let mut nodes = self.store_nodes(&no_hold)?;
        self.fetch(&addresses, since_ms, &mut nodes, &no_hold)?;
        asked.addresses.extend(addresses);
        Ok(())
    }

    fn new_addresses(&self, asked: &mut Asked) -> Result<Vec<String>, String> {
        for address in self.publisher.take_dropped() {
            asked.addresses.remove(&address);
        }
        let mut addresses = self
            .account
            .with_client(|client| client.delivery_addresses())
            .map_err(|e| e.to_string())?;
        addresses.retain(|address| !asked.addresses.contains(address));
        Ok(addresses)
    }

    /// Hands what `addresses` got since `since_ms` to the client, in the order it
    /// was sent. Returns how many messages that was.
    fn fetch(
        &self,
        addresses: &[String],
        since_ms: u64,
        nodes: &mut VecDeque<String>,
        holding: &Cell<Option<Instant>>,
    ) -> Result<usize, String> {
        let topics: Vec<String> = addresses.iter().map(|a| content_topic_for(a)).collect();
        let until_ms = now_ms() + OVERLAP_MS;
        let mut found = Vec::new();
        for topics in topics.chunks(QUERY_TOPICS) {
            for start_ms in (since_ms..until_ms).step_by(QUERY_RANGE_MS as usize) {
                let end_ms = until_ms.min(start_ms + QUERY_RANGE_MS);
                let mut query = topics_query(topics, start_ms, end_ms);
                loop {
                    let page = self.query(&query, nodes, holding)?;
                    found.extend(
                        page.messages
                            .into_iter()
                            .filter_map(StoredMessage::received),
                    );
                    let Some(cursor) = page.pagination_cursor else {
                        break;
                    };
                    query["paginationCursor"] = cursor.into();
                }
            }
        }
        // Stable, so messages of one time keep the order Store gives them.
        found.sort_by_key(|message| message.timestamp);
        let count = found.len();
        let (recorded_tx, recorded) = crossbeam_channel::bounded(1);
        self.feeds
            .send(Feed::Found(found, recorded_tx))
            .map_err(|_| "the account ended".to_owned())?;
        self.wait(&recorded, None, holding)?;
        Ok(count)
    }

    /// Asks the first of `nodes`, and the next ones once it fails.
    fn query(
        &self,
        query: &Value,
        nodes: &mut VecDeque<String>,
        holding: &Cell<Option<Instant>>,
    ) -> Result<crate::delivery::StorePage, String> {
        let query = query.to_string();
        loop {
            let Some(node) = nodes.front() else {
                return Err("no Store node answered".to_owned());
            };
            let page = self
                .ask(holding, |answer| {
                    self.publisher
                        .subscriber
                        .node
                        .store_query(&query, node, answer)
                })
                .and_then(|page| store_page(&page));
            match page {
                Ok(page) => return Ok(page),
                Err(e) if self.publisher.subscriber.subscribes.is_closed() => return Err(e),
                Err(e) => tracing::debug!("catch-up: Store node {node} failed: {e}"),
            }
            nodes.pop_front();
        }
    }

    fn store_nodes(&self, holding: &Cell<Option<Instant>>) -> Result<VecDeque<String>, String> {
        let nodes = self.ask(holding, |answer| {
            self.publisher.subscriber.node.info("StoreNodes", answer)
        })?;
        store_nodes(&nodes)
    }

    fn ask(
        &self,
        holding: &Cell<Option<Instant>>,
        call: impl FnOnce(Answer),
    ) -> Result<Value, String> {
        let (tx, answer) = crossbeam_channel::bounded(1);
        call(Box::new(move |res| {
            let _ = tx.send(delivery_outcome(res));
        }));
        self.wait(&answer, Some(ANSWER_TIMEOUT), holding)?
    }

    /// Waits for `rx`, until the account ends. Lets go of live messages that
    /// waited long enough.
    fn wait<T>(
        &self,
        rx: &Receiver<T>,
        timeout: Option<Duration>,
        holding: &Cell<Option<Instant>>,
    ) -> Result<T, String> {
        let began = Instant::now();
        loop {
            match rx.recv_timeout(POLL_INTERVAL) {
                Ok(value) => return Ok(value),
                Err(RecvTimeoutError::Disconnected) => return Err("no answer came".to_owned()),
                Err(RecvTimeoutError::Timeout) => {}
            }
            if self.publisher.subscriber.subscribes.is_closed() {
                return Err("the account ended".to_owned());
            }
            if timeout.is_some_and(|timeout| began.elapsed() > timeout) {
                return Err("delivery_module did not answer".to_owned());
            }
            if holding.get().is_some_and(|until| Instant::now() > until) {
                self.let_go(holding);
            }
        }
    }

    fn let_go(&self, holding: &Cell<Option<Instant>>) {
        if holding.take().is_some() {
            let _ = self.feeds.send(Feed::Held);
        }
    }

    fn listened_until(&self) -> Result<Option<u64>, String> {
        let listened = self.account.with_display(|d| match &d.chat_db {
            Some(chat_db) => persistence::listened_until(chat_db),
            None => Ok(None),
        });
        listened.map_err(|e| format!("reading when the account last listened failed: {e}"))
    }

    /// Keeps that the account has heard everything until `until_ms`.
    fn save(&self, until_ms: u64) {
        let saved = self.account.with_display(|d| match &d.chat_db {
            Some(chat_db) => persistence::save_listened_until(chat_db, until_ms),
            None => Ok(()),
        });
        if let Err(e) = saved {
            tracing::error!("saving when the account last listened failed: {e}");
        }
    }
}

/// The `storeQuery` JSON for what was published on `topics` in a range, with the
/// data, oldest first.
fn topics_query(topics: &[String], start_ms: u64, end_ms: u64) -> Value {
    json!({
        "requestId": "",
        "includeData": true,
        "paginationForward": true,
        "contentTopics": topics,
        "timeStart": start_ms * 1_000_000,
        "timeEnd": end_ms * 1_000_000,
        "paginationLimit": 100,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_begins_to_hear_when_it_starts_and_each_time_it_is_back() {
        let live = Live::default();
        let began = |started, online| {
            live.set(started, online);
            live.get().began
        };
        assert_eq!(began(false, false), 0);
        assert_eq!(began(true, false), 1);
        assert_eq!(began(true, true), 2);
        assert_eq!(began(true, true), 2);
        assert_eq!(began(true, false), 2);
        assert_eq!(began(true, true), 3);
    }

    #[test]
    fn a_message_is_dated_by_its_sender_but_never_in_the_future() {
        assert_eq!(sent_at(1_700_000_000_123_456_789), Some(1_700_000_000_123));
        assert_eq!(sent_at(0), None);
        assert_eq!(sent_at(-5), None);
        assert!(sent_at(i64::MAX).unwrap() <= now_ms());
    }
}
