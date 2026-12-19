//! Admission, cancellation and the public handles' shared view of a connection.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{Notify, Semaphore, mpsc, oneshot, watch};
use tokio::time::{Instant, timeout_at};

use super::{Negotiated, PUSH_BACKLOG, Pushes, Reply, driver, feature_bits, handshake};
use crate::client::KeyCache;
use crate::codec::{Kind, Response};
use crate::sql::Registry;
use crate::{ConnectOptions, Error, Feature, Result, SchemaToken};

#[derive(Clone, Copy)]
pub(super) struct Deadline(Option<(Instant, Duration)>);

impl Deadline {
    fn new(limit: Option<Duration>) -> Self {
        Self(limit.map(|duration| (Instant::now() + duration, duration)))
    }

    pub(super) fn expired(self) -> Option<Error> {
        self.0.and_then(|(at, limit)| (Instant::now() >= at).then_some(Error::Timeout(limit)))
    }

    pub(super) fn at(self) -> Option<Instant> {
        self.0.map(|(at, _)| at)
    }

    async fn wait<T>(self, operation: impl Future<Output = Result<T>>) -> Result<T> {
        match self.0 {
            Some((at, limit)) => {
                timeout_at(at, operation).await.map_err(|_| Error::Timeout(limit))?
            }
            None => operation.await,
        }
    }
}

/// The actor owns the byte credit until dispatch and the slot until reply
/// or cancellation, independently of the caller waiting for admission.
pub(super) struct Credit {
    pool: Arc<Semaphore>,
    count: usize,
}

impl Credit {
    async fn acquire(pool: &Arc<Semaphore>, count: u32) -> Result<Self> {
        pool.acquire_many(count).await.map_err(|_| Error::Closed)?.forget();
        Ok(Self { pool: Arc::clone(pool), count: count as usize })
    }
}

impl Drop for Credit {
    fn drop(&mut self) {
        self.pool.add_permits(self.count);
    }
}

pub(super) struct Pending {
    pub(super) reply: Reply,
    pub(super) pushes: Option<Pushes>,
    pub(super) deadline: Deadline,
    _permit: Credit,
}

pub(super) enum Command {
    Request {
        sync: u64,
        packet: Bytes,
        pending: Pending,
        generation: Option<u64>,
        _bytes: Credit,
    },
    Watch {
        key: Arc<str>,
        reply: oneshot::Sender<Result<Subscription>>,
        _permit: Credit,
        _bytes: Credit,
    },
    Fire {
        packet: Bytes,
        generation: Option<u64>,
    },
}

impl Command {
    pub(super) fn cancelled(&self) -> bool {
        match self {
            Self::Request { pending, .. } => pending.reply.is_closed(),
            Self::Watch { reply, .. } => reply.is_closed(),
            Self::Fire { .. } => false,
        }
    }
}

#[derive(Default)]
pub(super) struct SessionInfo {
    pub(super) token: SchemaToken,
    pub(super) features: u64,
}

pub(super) struct Shared {
    pub(super) sync: AtomicU64,
    pub(super) session: Mutex<SessionInfo>,
    pub(super) queue: Mutex<VecDeque<Command>>,
    pub(super) available: Notify,
    pub(super) cancelled: Arc<Notify>,
    pub(super) unsubscribed: Arc<Notify>,
    pub(super) slots: Arc<Semaphore>,
    pub(super) bytes: Arc<Semaphore>,
    pub(super) close: watch::Sender<bool>,
    pub(super) reset: watch::Sender<Option<u64>>,
}

impl Shared {
    pub(super) fn stop(&self) {
        self.slots.close();
        self.bytes.close();
        self.close.send_replace(true);
    }

    pub(super) fn session(&self) -> std::sync::MutexGuard<'_, SessionInfo> {
        self.session.lock().expect("session state poisoned")
    }

    pub(super) fn queue(&self) -> std::sync::MutexGuard<'_, VecDeque<Command>> {
        self.queue.lock().expect("request queue poisoned")
    }

    fn submit(&self, command: Command) -> Result<()> {
        let mut queue = self.queue();
        if self.slots.is_closed() {
            return Err(Error::Closed);
        }
        queue.push_back(command);
        drop(queue);
        self.available.notify_one();
        Ok(())
    }
}

/// Only user handles hold this Arc. The driver must not keep itself alive.
struct Inner {
    shared: Arc<Shared>,
    negotiated: Negotiated,
    finished: watch::Receiver<()>,
    request_timeout: Option<Duration>,
    max_bytes: usize,
    max_requests: usize,
    stream: AtomicU64,
    statements: Registry,
    keys: KeyCache,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.shared.stop();
    }
}

#[derive(Clone)]
pub(crate) struct Handle(Arc<Inner>);

/// Notifies the actor only on abandoned calls, never on the successful hot path.
struct OnCancel<'a>(Option<&'a Notify>);
impl Drop for OnCancel<'_> {
    fn drop(&mut self) {
        if let Some(notify) = self.0 {
            notify.notify_one();
        }
    }
}

impl Handle {
    pub(crate) async fn connect(options: ConnectOptions) -> Result<Self> {
        options.validate()?;
        let (link, negotiated) = handshake(&options).await?;
        let (max_requests, max_bytes) = options.limits();
        let shared = Arc::new(Shared {
            sync: AtomicU64::new(1),
            session: Mutex::new(SessionInfo {
                token: SchemaToken::default(),
                features: feature_bits(&negotiated.features),
            }),
            queue: Mutex::default(),
            available: Notify::new(),
            cancelled: Arc::default(),
            unsubscribed: Arc::default(),
            slots: Arc::new(Semaphore::new(max_requests)),
            bytes: Arc::new(Semaphore::new(max_bytes)),
            close: watch::channel(false).0,
            reset: watch::channel(None).0,
        });
        let (done, finished) = watch::channel(());
        let request_timeout = options.request_timeout_value();
        tokio::spawn(driver::run(Arc::clone(&shared), options, link, done));
        Ok(Self(Arc::new(Inner {
            shared,
            negotiated,
            finished,
            request_timeout,
            max_bytes,
            max_requests,
            stream: AtomicU64::new(1),
            statements: Registry::default(),
            keys: KeyCache::default(),
        })))
    }

    pub(crate) fn negotiated(&self) -> &Negotiated {
        &self.0.negotiated
    }
    pub(crate) fn statements(&self) -> &Registry {
        &self.0.statements
    }
    pub(crate) fn keys(&self) -> &KeyCache {
        &self.0.keys
    }
    pub(crate) fn same_connection(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
    pub(crate) fn supports(&self, feature: Feature) -> bool {
        self.0.shared.session().features & (1 << feature.code()) != 0
    }
    pub(crate) fn schema_token(&self) -> SchemaToken {
        self.0.shared.session().token
    }
    pub(crate) fn generation(&self) -> u64 {
        self.schema_token().generation
    }
    pub(crate) fn next_sync(&self) -> u64 {
        self.0.shared.sync.fetch_add(1, Ordering::Relaxed)
    }
    pub(crate) fn next_stream_id(&self) -> u64 {
        self.0.stream.fetch_add(1, Ordering::Relaxed)
    }
    fn request_timeout(&self) -> Option<Duration> {
        self.0.request_timeout
    }

    /// A logical operation may use several wire requests (e.g. schema reads).
    pub(crate) async fn within_timeout<T>(
        &self,
        operation: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        Deadline::new(self.request_timeout()).wait(operation).await
    }

    async fn admit(&self, len: usize) -> Result<(Credit, Credit)> {
        let shared = &self.0.shared;
        if len > self.0.max_bytes {
            return Err(Error::InvalidInput("request exceeds max_queued_bytes"));
        }
        let slots = Credit::acquire(&shared.slots, 1).await?;
        let bytes =
            Credit::acquire(&shared.bytes, u32::try_from(len).expect("validated byte budget"))
                .await?;
        Ok((slots, bytes))
    }

    async fn submit(
        &self,
        sync: u64,
        packet: Bytes,
        generation: Option<u64>,
        pushes: Option<Pushes>,
        deadline: Deadline,
    ) -> Result<oneshot::Receiver<Result<Response>>> {
        let (permit, bytes) = self.admit(packet.len()).await?;
        let (reply, response) = oneshot::channel();
        let pending = Pending { reply, pushes, deadline, _permit: permit };
        self.0.shared.submit(Command::Request {
            sync,
            packet,
            generation,
            pending,
            _bytes: bytes,
        })?;
        Ok(response)
    }

    pub(crate) async fn request(&self, sync: u64, packet: Bytes) -> Result<Response> {
        self.request_in(sync, packet, None).await
    }

    pub(crate) async fn request_in(
        &self,
        sync: u64,
        packet: Bytes,
        generation: Option<u64>,
    ) -> Result<Response> {
        self.round_trip(sync, packet, generation, Deadline::new(self.request_timeout())).await
    }

    /// The registry, not its caller, owns an admitted PREPARE until its reply.
    pub(crate) async fn prepare_in(
        &self,
        sync: u64,
        packet: Bytes,
        generation: u64,
    ) -> Result<Response> {
        // An abandoned PREPARE may still succeed. Allow the registry to
        // release its ID, but never hold the session open forever solely for
        // cleanup. A lost PREPARE reply cannot be reconciled on this link.
        let wait = self.round_trip(sync, packet, Some(generation), Deadline(None));
        let Some(limit) = self.request_timeout() else { return wait.await };
        let grace = limit.saturating_add(super::CLOSE_DRAIN);
        if let Ok(result) = tokio::time::timeout(grace, wait).await {
            result
        } else {
            self.0.shared.reset.send_replace(Some(generation));
            Err(Error::Timeout(limit))
        }
    }

    async fn round_trip(
        &self,
        sync: u64,
        packet: Bytes,
        generation: Option<u64>,
        deadline: Deadline,
    ) -> Result<Response> {
        deadline
            .wait(async {
                let mut guard = OnCancel(None);
                let response = self.submit(sync, packet, generation, None, deadline).await?;
                guard.0 = Some(&self.0.shared.cancelled);
                let result = response.await.map_err(|_| Error::Closed)?;
                guard.0 = None;
                resolve(result?)
            })
            .await
    }

    pub(crate) async fn request_with_pushes(&self, sync: u64, packet: Bytes) -> Result<PushStream> {
        let deadline = Deadline::new(self.request_timeout());
        let (tx, pushes) = mpsc::channel(PUSH_BACKLOG);
        let response = deadline.wait(self.submit(sync, packet, None, Some(tx), deadline)).await?;
        Ok(PushStream { pushes, response, deadline, handle: self.clone(), completed: None })
    }

    /// Rollback must remain ordered after all commands submitted on its stream.
    /// Under sustained cleanup pressure terminate the session instead of losing
    /// rollbacks, spawning unbounded tasks or blocking in Drop.
    pub(crate) fn fire(&self, packet: Bytes, generation: Option<u64>) {
        let shared = &self.0.shared;
        if shared.slots.is_closed() || generation.is_some_and(|g| g != self.generation()) {
            return;
        }
        let mut queue = shared.queue();
        if queue.len() >= self.0.max_requests.saturating_add(1024) {
            drop(queue);
            shared.stop();
            return;
        }
        queue.push_back(Command::Fire { packet, generation });
        drop(queue);
        shared.available.notify_one();
    }

    pub(crate) async fn watch(&self, key: Arc<str>) -> Result<Subscription> {
        Deadline::new(self.request_timeout())
            .wait(async {
                let (permit, bytes) = self.admit(key.len()).await?;
                let mut guard = OnCancel(Some(&self.0.shared.cancelled));
                let (reply, response) = oneshot::channel();
                self.0.shared.submit(Command::Watch {
                    key,
                    reply,
                    _permit: permit,
                    _bytes: bytes,
                })?;
                let mut sub = response.await.map_err(|_| Error::Closed)??;
                guard.0 = None;
                let generation = sub.generation;
                sub.receiver
                    .wait_for(|value| value.as_ref().is_some_and(|v| v.generation >= generation))
                    .await
                    .map_err(|_| Error::Closed)?;
                Ok(sub)
            })
            .await
    }

    pub(crate) async fn close(&self) {
        let mut finished = self.0.finished.clone();
        self.0.shared.stop();
        // Only the driver owns the sender. Its destruction is the common
        // completion barrier, including during backoff or handshake.
        let _ = finished.changed().await;
    }
}

fn resolve(response: Response) -> Result<Response> {
    if response.kind == Kind::Error { Err(response.into_error().into()) } else { Ok(response) }
}

pub(crate) struct PushStream {
    pushes: mpsc::Receiver<Bytes>,
    response: oneshot::Receiver<Result<Response>>,
    deadline: Deadline,
    handle: Handle,
    completed: Option<Result<Response>>,
}

impl PushStream {
    pub(crate) async fn next(&mut self) -> Result<Option<Bytes>> {
        let chunk = self.deadline.wait(async { Ok(self.pushes.recv().await) }).await?;
        if chunk.is_none() && self.completed.is_none() {
            let reply = (&mut self.response).await.unwrap_or(Err(Error::Closed));
            if let Err(Error::Timeout(limit)) = &reply {
                let limit = *limit;
                self.completed = Some(reply);
                return Err(Error::Timeout(limit));
            }
            self.completed = Some(reply);
        }
        Ok(chunk)
    }

    pub(crate) async fn finish(mut self) -> Result<Response> {
        self.pushes.close();
        if let Some(reply) = self.completed.take() {
            return resolve(reply?);
        }
        self.deadline
            .wait(async {
                let reply = (&mut self.response).await.map_err(|_| Error::Closed)??;
                resolve(reply)
            })
            .await
    }
}

impl Drop for PushStream {
    fn drop(&mut self) {
        self.response.close();
        self.handle.0.shared.cancelled.notify_one();
    }
}

pub(crate) struct Event {
    pub(super) generation: u64,
    pub(crate) bytes: Bytes,
}

pub(crate) struct Subscription {
    pub(crate) receiver: watch::Receiver<Option<Event>>,
    pub(super) generation: u64,
    // Fields drop in order. Notify after the receiver count has changed,
    // including cancellation while waiting for the first event.
    pub(super) _cleanup: Cleanup,
}

pub(super) struct Cleanup(pub(super) Arc<Notify>);
impl Drop for Cleanup {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}
