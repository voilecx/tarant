//! Server-pushed notifications for a broadcast key.
//!
//! A [`Watcher`] is a subscription to one key set with `box.broadcast()` on
//! the server. It behaves like a `tokio::sync::watch` receiver: it holds the
//! latest value, coalesces updates the consumer was too slow to see, and
//! survives reconnects — the connection task re-subscribes for you, so a
//! dropped link is a gap in delivery, never a lost subscription.

use std::sync::Arc;

use serde::de::DeserializeOwned;

use crate::connection::{Handle, Subscription};
use crate::error::{Error, Result};

/// A live subscription to a broadcast key.
///
/// ```no_run
/// # use tarant::Client;
/// # async fn demo(client: Client) -> tarant::Result<()> {
/// let mut config = client.watch("app.config").await?;
/// loop {
///     let value: serde_json::Value = config.get()?;
///     // ... apply the new config ...
///     if config.changed().await.is_err() {
///         break; // the client was closed
///     }
/// }
/// # Ok(()) }
/// ```
///
/// Dropping the watcher unsubscribes; when the last watcher for a key goes,
/// the client tells the server to stop sending.
pub struct Watcher {
    subscription: Subscription,
    key: Arc<str>,
    _handle: Handle,
}

impl Watcher {
    pub(crate) async fn subscribe(handle: Handle, key: String) -> Result<Self> {
        let key: Arc<str> = key.into();
        let subscription = handle.watch(Arc::clone(&key)).await?;
        Ok(Self { subscription, key, _handle: handle })
    }

    /// The current value, decoded as `R`.
    ///
    /// Returns whatever the most recent `box.broadcast()` carried. A key that
    /// was broadcast with no value decodes as it would from `nil` — often
    /// `Option::None` or unit.
    pub fn get<R: DeserializeOwned>(&self) -> Result<R> {
        // Clone out (a `Bytes` clone is a refcount bump) and release the
        // watch lock before decoding: deserialising is the caller's work and
        // must not block the connection task from publishing the next event.
        let bytes =
            self.subscription.receiver.borrow().as_ref().ok_or(Error::Closed)?.bytes.clone();
        rmp_serde::from_slice(&bytes).map_err(Error::decode)
    }

    /// Wait until the value changes from the one last observed.
    ///
    /// Returns `Ok(())` when a new value is ready, or [`Error::Closed`] if the
    /// client shut down. Mirrors [`tokio::sync::watch::Receiver::changed`]:
    /// call [`get`](Self::get) afterwards to read it.
    pub async fn changed(&mut self) -> Result<()> {
        self.subscription.receiver.changed().await.map_err(|_| Error::Closed)
    }

    /// The key this watches.
    pub fn key(&self) -> &str {
        &self.key
    }
}

impl std::fmt::Debug for Watcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Watcher").field("key", &self.key).finish_non_exhaustive()
    }
}
