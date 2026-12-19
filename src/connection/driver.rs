//! One actor owns the wire. Admission stays bounded while disconnected: the
//! very same FIFO feeds a live link and buffers work during reconnect.

use std::collections::HashMap;
use std::future::{pending, poll_fn};
use std::hash::{BuildHasher, RandomState};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use futures_core::Stream;
use futures_sink::Sink;
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tracing::{info, warn};

use super::handle::{Cleanup, Command, Event, SessionInfo, Shared, Subscription};
use super::{
    BATCH, CLOSE_DRAIN, HIGH_WATER, Link, PendingMap, enqueue, feature_bits, handshake,
    watch_packet,
};
use crate::codec::{Kind, Request, Response};
use crate::iproto::request;
use crate::{ConnectOptions, Error, Feature, Reconnect, Result, SchemaToken};

const SHUTDOWN: &str = "box.shutdown";

type Watches = HashMap<Arc<str>, watch::Sender<Option<Event>>>;

struct Driver {
    shared: Arc<Shared>,
    options: ConnectOptions,
    close: watch::Receiver<bool>,
    pending: PendingMap,
    watchers: Watches,
    generation: u64,
    features: u64,
    next_push_expiry: Option<Instant>,
}

/// A link is never replaced in place. Its buffers, heartbeat and socket die
/// together *before* any backoff, including on a protocol or heartbeat error.
pub(super) async fn run(
    shared: Arc<Shared>,
    options: ConnectOptions,
    link: Link,
    done: watch::Sender<()>,
) {
    let close = shared.close.subscribe();
    let features = shared.session().features;
    let mut driver = Driver {
        shared,
        options,
        close,
        pending: PendingMap::default(),
        watchers: Watches::new(),
        generation: 0,
        features,
        next_push_expiry: None,
    };
    driver.drive(link).await;
    driver.shared.stop();
    driver.shared.queue().clear();
    drop(driver);
    drop(done);
}

async fn at(deadline: Option<Instant>) {
    match deadline {
        Some(at) => sleep_until(at).await,
        None => pending().await,
    }
}

async fn closing(receiver: &mut watch::Receiver<bool>) {
    let _ = receiver.wait_for(|closed| *closed).await;
}

impl Driver {
    async fn drive(&mut self, mut link: Link) {
        loop {
            let outcome = self.connected(&mut link).await;
            drop(link);
            self.pending.clear(); // Closing the oneshots maps to Error::Closed.
            self.next_push_expiry = None;
            if self.shared.slots.is_closed() {
                return;
            }
            if let Err(error) = outcome {
                warn!(%error, "connection lost");
            }
            let Some(replacement) = self.reconnect().await else { return };
            link = replacement;
        }
    }

    fn setup_watches(&mut self) {
        if self.features & (1 << Feature::Watchers.code()) == 0 {
            // A downgrade closes existing receivers rather than waiting for
            // events the new peer cannot supply.
            self.watchers.clear();
            return;
        }
        self.watchers.retain(|_, sender| sender.receiver_count() > 0);
        self.watchers.entry(Arc::from(SHUTDOWN)).or_insert_with(|| watch::channel(None).0);
    }

    async fn connected(&mut self, link: &mut Link) -> Result<()> {
        self.setup_watches();
        let mut replay: Vec<_> = self.watchers.keys().cloned().collect();
        let mut replay_deadline =
            (!replay.is_empty()).then(|| Instant::now() + self.options.connect_timeout_value());
        let interval = self.options.keepalive_interval();
        let mut heartbeat = interval.map(|d| Instant::now() + d);
        let mut pinged = false;
        let mut backlog = !self.shared.queue().is_empty();
        let mut reset = self.shared.reset.subscribe();
        let generation = self.generation;
        loop {
            if self.shared.slots.is_closed() {
                return self.drain(link).await;
            }
            while link.writer.write_buffer().len() < HIGH_WATER {
                let Some(key) = replay.pop() else { break };
                if self.watchers.contains_key(&key) {
                    enqueue(link, watch_packet(request::WATCH, &key)?)?;
                }
            }
            let flush = !link.writer.write_buffer().is_empty();
            if !flush && replay.is_empty() {
                replay_deadline = None;
            }
            let writable =
                link.writer.write_buffer().len() < HIGH_WATER && replay_deadline.is_none();
            tokio::select! {
                () = closing(&mut self.close) => return self.drain(link).await,
                () = async { let _ = reset.wait_for(|g| *g == Some(generation)).await; } => return Err(Error::Closed),
                () = at(replay_deadline) => return Err(Error::Timeout(self.options.connect_timeout_value())),
                () = at(self.next_push_expiry) => self.prune(),
                () = self.shared.cancelled.notified() => self.prune(),
                () = self.shared.unsubscribed.notified(), if writable => self.remove_unused(link)?,
                () = async { if !backlog { self.shared.available.notified().await; } }, if writable => {
                    backlog = self.dispatch_batch(link)?;
                }
                packet = poll_fn(|cx| Pin::new(&mut link.reader).poll_next(cx)) => {
                    let response = packet.ok_or(Error::Closed)??;
                    pinged = false;
                    heartbeat = interval.map(|d| Instant::now() + d);
                    if self.receive(link, response)? { return self.drain(link).await; }
                }
                result = poll_fn(|cx| Pin::new(&mut link.writer).poll_flush(cx)), if flush => result?,
                () = at(heartbeat) => {
                    let delay = interval.expect("heartbeat enabled");
                    if pinged { return Err(Error::Timeout(delay)); }
                    pinged = true;
                    heartbeat = Some(Instant::now() + delay);
                    let sync = self.shared.sync.fetch_add(1, Ordering::Relaxed);
                    enqueue(link, Request::new(request::PING, sync, None).finish()?)?;
                }
            }
        }
    }

    fn dispatch_batch(&mut self, link: &mut Link) -> Result<bool> {
        for _ in 0..BATCH {
            if link.writer.write_buffer().len() >= HIGH_WATER || self.shared.slots.is_closed() {
                return Ok(true);
            }
            let command = self.shared.queue().pop_front();
            let Some(command) = command else { return Ok(false) };
            if command.cancelled() {
                continue;
            }
            match command {
                Command::Request { sync, packet, pending, generation, .. } => {
                    if let Some(err) = pending.deadline.expired() {
                        let _ = pending.reply.send(Err(err));
                        continue;
                    }
                    if generation.is_some_and(|g| g != self.generation) {
                        let _ = pending.reply.send(Err(Error::Closed));
                        continue;
                    }
                    // A queued request can straddle a feature downgrade. No
                    // parsing on a peer implementing all client operations.
                    if self.features & REQUIRED != REQUIRED
                        && Request::requirements(&packet)? & !self.features != 0
                    {
                        let _ =
                            pending.reply.send(Err(Error::Unsupported("request on this server")));
                        continue;
                    }
                    if pending.pushes.is_some() {
                        if let Some(at) = pending.deadline.at() {
                            self.next_push_expiry =
                                Some(self.next_push_expiry.map_or(at, |old| old.min(at)));
                        }
                    }
                    enqueue(link, packet)?;
                    self.pending.insert(sync, pending);
                }
                Command::Fire { packet, generation } => {
                    if generation.is_none_or(|g| g == self.generation) {
                        enqueue(link, packet)?;
                    }
                }
                Command::Watch { key, reply, .. } => {
                    if self.features & (1 << Feature::Watchers.code()) == 0 {
                        let _ = reply.send(Err(Error::Unsupported("watchers")));
                        continue;
                    }
                    let receiver = if let Some(sender) = self.watchers.get(&key) {
                        sender.subscribe()
                    } else {
                        enqueue(link, watch_packet(request::WATCH, &key)?)?;
                        let (sender, receiver) = watch::channel(None);
                        self.watchers.insert(key, sender);
                        receiver
                    };
                    let _ = reply.send(Ok(Subscription {
                        receiver,
                        generation: self.generation,
                        _cleanup: Cleanup(Arc::clone(&self.shared.unsubscribed)),
                    }));
                }
            }
        }
        Ok(true)
    }

    fn receive(&mut self, link: &mut Link, response: Response) -> Result<bool> {
        if let Some(version) = response.schema_version {
            let mut session = self.shared.session();
            session.token.version = session.token.version.max(version);
        }
        match response.kind {
            Kind::Ok | Kind::Error => {
                if let Some(pending) = self.pending.remove(&response.sync) {
                    let result = pending.deadline.expired().map_or(Ok(response), Err);
                    let _ = pending.reply.send(result);
                } else if response.sync == 0 && response.kind == Kind::Error {
                    return Err(response.into_error().into());
                }
            }
            Kind::Chunk => {
                if let Some(pushes) =
                    self.pending.get(&response.sync).and_then(|p| p.pushes.as_ref())
                {
                    if let Some(chunk) = response.chunk_bytes() {
                        if let Err(mpsc::error::TrySendError::Full(_)) = pushes.try_send(chunk) {
                            let pending =
                                self.pending.remove(&response.sync).expect("matched push");
                            let _ = pending.reply.send(Err(Error::protocol(
                                "push consumer fell more than 1024 chunks behind",
                            )));
                        }
                    }
                }
            }
            Kind::Event => {
                let Some((key, data)) = response.event() else { return Ok(false) };
                if let Some(sender) = self.watchers.get(key) {
                    // Do not pin an entire socket read buffer in a cached value.
                    sender.send_replace(Some(Event {
                        generation: self.generation,
                        bytes: Bytes::copy_from_slice(data),
                    }));
                    if key == SHUTDOWN && data == [0xc3] {
                        return Ok(true);
                    }
                    enqueue(link, watch_packet(request::WATCH, key)?)?;
                }
            }
        }
        Ok(false)
    }

    fn remove_unused(&mut self, link: &mut Link) -> Result<()> {
        let mut result = Ok(());
        self.watchers.retain(|key, sender| {
            if key.as_ref() == SHUTDOWN || sender.receiver_count() > 0 {
                return true;
            }
            if link.writer.write_buffer().len() >= HIGH_WATER {
                self.shared.unsubscribed.notify_one();
                return true;
            }
            if result.is_ok() {
                result =
                    watch_packet(request::UNWATCH, key).and_then(|packet| enqueue(link, packet));
            }
            false
        });
        result
    }

    fn prune(&mut self) {
        self.shared.queue().retain(|command| !command.cancelled());
        self.next_push_expiry = None;
        let now = Instant::now();
        let mut expired = Vec::new();
        self.pending.retain(|sync, pending| {
            if pending.reply.is_closed() {
                return false;
            }
            if pending.pushes.is_some() {
                if let Some(at) = pending.deadline.at() {
                    if at <= now {
                        expired.push(*sync);
                    } else {
                        self.next_push_expiry =
                            Some(self.next_push_expiry.map_or(at, |old| old.min(at)));
                    }
                }
            }
            true
        });
        for sync in expired {
            if let Some(pending) = self.pending.remove(&sync) {
                let _ =
                    pending.reply.send(Err(pending.deadline.expired().expect("deadline elapsed")));
            }
        }
    }

    async fn drain(&mut self, link: &mut Link) -> Result<()> {
        let limit = self.options.request_timeout_value().unwrap_or(CLOSE_DRAIN);
        if self.options.reconnect_policy() == Reconnect::Never {
            self.shared.stop();
        }
        timeout(limit, async {
            while !self.pending.is_empty() {
                tokio::select! {
                    packet = poll_fn(|cx| Pin::new(&mut link.reader).poll_next(cx)) => {
                        self.receive(link, packet.ok_or(Error::Closed)??)?;
                    }
                    result = poll_fn(|cx| Pin::new(&mut link.writer).poll_flush(cx)), if !link.writer.write_buffer().is_empty() => result?,
                    () = self.shared.cancelled.notified() => self.prune(),
                }
            }
            poll_fn(|cx| Pin::new(&mut link.writer).poll_close(cx)).await
        }).await.map_err(|_| Error::Timeout(limit))?
    }

    async fn reconnect(&mut self) -> Option<Link> {
        let Reconnect::Backoff { min, max } = self.options.reconnect_policy() else { return None };
        let mut delay = min;
        loop {
            let pause = jitter(min, delay);
            let wait = async {
                sleep(pause).await;
                handshake(&self.options).await
            };
            tokio::pin!(wait);
            let result = loop {
                tokio::select! {
                    () = closing(&mut self.close) => return None,
                    () = self.shared.cancelled.notified() => self.shared.queue().retain(|cmd| !cmd.cancelled()),
                    result = &mut wait => break result,
                }
            };
            match result {
                Ok((link, negotiated)) => {
                    self.generation += 1;
                    self.features = feature_bits(&negotiated.features);
                    *self.shared.session() = SessionInfo {
                        token: SchemaToken { generation: self.generation, version: 0 },
                        features: self.features,
                    };
                    info!(server = %negotiated.server_version, "reconnected");
                    return Some(link);
                }
                Err(error) => {
                    delay = delay.saturating_mul(2).min(max);
                    warn!(%error, ?delay, "reconnect failed");
                }
            }
        }
    }
}

const REQUIRED: u64 = (1 << Feature::Streams.code())
    | (1 << Feature::Transactions.code())
    | (1 << Feature::SpaceAndIndexNames.code())
    | (1 << Feature::Pagination.code())
    | (1 << Feature::WatchOnce.code())
    | (1 << Feature::IsSync.code())
    | (1 << Feature::InsertArrow.code());

fn jitter(min: Duration, delay: Duration) -> Duration {
    let floor = min.max(delay / 2);
    let spread = delay.saturating_sub(floor).as_nanos();
    let sample = u128::from(RandomState::new().hash_one(delay)) % (spread + 1);
    floor + Duration::from_nanos(u64::try_from(sample).expect("sample is a reduced u64"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn backoff_never_undercuts_configured_minimum() {
        let min = Duration::from_secs(1);
        assert_eq!(jitter(min, min), min);
        assert!((min..=min * 2).contains(&jitter(min, min * 2)));
    }
}
