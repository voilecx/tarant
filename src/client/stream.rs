//! Ordered requests and cancellation-safe transaction control.

use std::fmt;
use std::marker::PhantomData;

use serde::Serialize;
use serde::de::DeserializeOwned;

use super::{Dml, TxOptions, one};
use crate::codec::{Request, Response};
use crate::connection::Handle;
use crate::error::{Error, Result};
use crate::iproto::{Feature, Isolation, Iter, key, request};
use crate::sql::{self, Exec, Rows, Statement, StreamScope};
use crate::tuple::{Args, Key};
use crate::update::Update;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Idle,
    Active(u64),
    // Arbitrary SQL or Lua may have started a transaction on this link.
    Raw(u64),
    // Only a confirmed rollback can make this stream safe again.
    Failed(u64),
    // Even a successful cleanup cannot establish whether COMMIT took effect.
    Unknown(u64),
}

impl State {
    const fn pinned(self) -> Option<u64> {
        match self {
            Self::Idle => None,
            Self::Active(g) | Self::Raw(g) | Self::Failed(g) | Self::Unknown(g) => Some(g),
        }
    }

    fn generation(self, current: u64) -> Result<u64> {
        if matches!(self, Self::Unknown(_)) {
            return Err(Error::TransactionOutcomeUnknown);
        }
        if self.pinned().is_some_and(|g| g != current) {
            return Err(Error::Closed);
        }
        if matches!(self, Self::Failed(_)) {
            return Err(Error::TransactionAborted);
        }
        Ok(current)
    }

    async fn commit(
        &mut self,
        generation: u64,
        reply: impl Future<Output = Result<Response>>,
    ) -> Result<()> {
        *self = Self::Unknown(generation);
        match reply.await {
            Ok(_) => {
                *self = Self::Idle;
                Ok(())
            }
            Err(error @ Error::Server(_)) => {
                *self = Self::Failed(generation);
                Err(error)
            }
            Err(_) => Err(Error::TransactionOutcomeUnknown),
        }
    }
}

/// An ordered request sequence, and the scope of an interactive transaction.
///
/// Use [`begin`](Self::begin), [`space`](Self::space) and [`commit`](Self::commit)
/// for managed transactions. Requests made on the parent [`Client`](crate::Client)
/// or its spaces are **not** part of this stream. Dropping a stream sends a
/// best-effort rollback on the original connection if a transaction may be open.
///
/// SQL, prepared statements and Lua are escape hatches. Inside a managed
/// transaction, **do not** use them to start, commit or roll back transactions,
/// even indirectly: the client cannot observe successful transaction control in
/// arbitrary code. If you manage boundaries yourself, use a separate stream and
/// raw commands throughout. A stream used for raw commands stays pinned to its
/// connection until an explicit [`rollback`](Self::rollback) or drop.
///
/// A disconnected transaction fails with [`Error::Closed`]. After cancellation,
/// timeout or an error that may have aborted the transaction, roll back or drop
/// the stream before doing more work. If a commit reply is lost, reconcile the
/// outcome independently; never retry the commit.
pub struct Stream {
    handle: Handle,
    id: u64,
    state: State,
}

impl Stream {
    pub(super) fn new(handle: Handle) -> Self {
        Self { id: handle.next_stream_id(), handle, state: State::Idle }
    }

    fn generation(&self) -> Result<u64> {
        let generation = self.state.generation(self.handle.generation())?;
        if !self.handle.supports(Feature::Streams) {
            return Err(Error::Unsupported("streams (server is older than 2.10)"));
        }
        Ok(generation)
    }

    /// Begin a managed transaction on an idle stream (Tarantool 2.10+).
    ///
    /// ```no_run
    /// # use tarant::{Client, Isolation, TxOptions};
    /// # async fn demo(client: Client) -> tarant::Result<()> {
    /// let mut tx = client.stream();
    /// tx.begin(Isolation::ReadConfirmed).await?;
    /// tx.space::<(u64, String)>("users").insert(&(1, "Ann".into())).await?;
    /// tx.commit().await?;
    ///
    /// let mut bounded = client.stream();
    /// bounded.begin(TxOptions::new().timeout(std::time::Duration::from_secs(3))).await?;
    /// # Ok(()) }
    /// ```
    pub async fn begin(&mut self, options: impl Into<TxOptions>) -> Result<()> {
        let generation = self.generation()?;
        if self.state != State::Idle {
            return Err(Error::InvalidInput("begin requires an idle stream"));
        }
        if !self.handle.supports(Feature::Transactions) {
            return Err(Error::Unsupported("transactions (server is older than 2.10)"));
        }
        let options = options.into();
        if options.synchronous && !self.handle.supports(Feature::IsSync) {
            return Err(Error::Unsupported("synchronous transactions (server is older than 3.2)"));
        }
        let sync = self.handle.next_sync();
        let mut req = Request::new(request::BEGIN, sync, Some(self.id));
        if !matches!(options.isolation, Isolation::Default) {
            req = req.uint(key::TXN_ISOLATION, options.isolation.code());
        }
        if let Some(timeout) = options.timeout {
            if timeout.is_zero() {
                return Err(Error::InvalidInput("transaction timeout must be positive"));
            }
            req = req.f64(key::TIMEOUT, timeout.as_secs_f64());
        }
        if options.synchronous {
            req = req.bool(key::IS_SYNC, true);
        }
        let packet = req.finish()?;
        self.state = State::Failed(generation);
        let result = self.handle.request_in(sync, packet, Some(generation)).await;
        match &result {
            Ok(_) => self.state = State::Active(generation),
            Err(Error::Server(_)) => self.state = State::Idle,
            Err(_) => {}
        }
        result.map(drop)
    }

    /// Commit the transaction opened by [`begin`](Self::begin).
    ///
    /// If the reply is lost, returns [`Error::TransactionOutcomeUnknown`].
    /// Cancelling the future has the same effect on subsequent operations.
    pub async fn commit(&mut self) -> Result<()> {
        let generation = self.generation()?;
        if !matches!(self.state, State::Active(_)) {
            return Err(Error::InvalidInput("commit requires a managed transaction"));
        }
        let sync = self.handle.next_sync();
        let packet = Request::new(request::COMMIT, sync, Some(self.id)).finish()?;
        let reply = self.handle.request_in(sync, packet, Some(generation));
        self.state.commit(generation, reply).await
    }

    /// Roll back an open or possibly open transaction and release the pin.
    ///
    /// Acknowledged cleanup after a lost commit reply still returns
    /// [`Error::TransactionOutcomeUnknown`]: it cannot undo a successful commit.
    pub async fn rollback(&mut self) -> Result<()> {
        let Some(generation) = self.state.pinned() else {
            return Err(Error::InvalidInput("rollback requires a non-idle stream"));
        };
        let unknown = matches!(self.state, State::Unknown(_));
        if !unknown {
            if self.handle.generation() != generation {
                return Err(Error::Closed);
            }
            self.state = State::Failed(generation);
        }
        let sync = self.handle.next_sync();
        let packet = Request::new(request::ROLLBACK, sync, Some(self.id)).finish()?;
        let result = self.handle.request_in(sync, packet, Some(generation)).await;
        if result.is_ok() {
            self.state = State::Idle;
        }
        if unknown {
            return Err(Error::TransactionOutcomeUnknown);
        }
        result.map(drop)
    }

    /// Borrow this stream for typed requests on a named space.
    pub fn space<'a, T>(&'a mut self, name: &'a str) -> StreamSpace<'a, T> {
        StreamSpace { stream: self, name, _tuple: PhantomData }
    }

    fn operation(&mut self) -> Result<Operation<'_>> {
        let generation = self.generation()?;
        Ok(Operation { handle: &self.handle, id: self.id, generation, state: &mut self.state })
    }

    /// Like [`Client::call`](crate::Client::call), within this stream.
    /// Do not change transaction boundaries inside a managed transaction.
    pub async fn call<R: DeserializeOwned>(&mut self, name: &str, args: impl Args) -> Result<R> {
        self.lua(request::CALL, key::FUNCTION_NAME, name, args).await
    }

    /// Like [`Client::eval`](crate::Client::eval), within this stream.
    /// Do not change transaction boundaries inside a managed transaction.
    pub async fn eval<R: DeserializeOwned>(&mut self, expr: &str, args: impl Args) -> Result<R> {
        self.lua(request::EVAL, key::EXPR, expr, args).await
    }

    /// Like [`Client::call_one`](crate::Client::call_one), within this stream.
    pub async fn call_one<T: DeserializeOwned>(
        &mut self,
        name: &str,
        args: impl Args,
    ) -> Result<T> {
        let (value,) = self.call(name, args).await?;
        Ok(value)
    }

    /// Like [`Client::eval_one`](crate::Client::eval_one), within this stream.
    pub async fn eval_one<T: DeserializeOwned>(
        &mut self,
        expr: &str,
        args: impl Args,
    ) -> Result<T> {
        let (value,) = self.eval(expr, args).await?;
        Ok(value)
    }

    async fn lua<R: DeserializeOwned>(
        &mut self,
        ty: u64,
        field: u8,
        text: &str,
        args: impl Args,
    ) -> Result<R> {
        let op = self.operation()?;
        let sync = op.handle.next_sync();
        let packet = Request::new(ty, sync, Some(op.id))
            .str(field, text)
            .array(key::TUPLE, &args)?
            .finish()?;
        let request = op.handle.request_in(sync, packet, Some(op.generation));
        op.raw(request, Response::data).await
    }

    /// Like [`Client::query`](crate::Client::query), within this stream.
    pub async fn query<T: DeserializeOwned>(
        &mut self,
        sql: &str,
        params: impl Args,
    ) -> Result<Rows<T>> {
        let op = self.operation()?;
        let request = sql::run_text(op.handle, Some(op.scope()), sql, params);
        op.raw(request, sql::rows).await
    }

    /// Like [`Client::execute`](crate::Client::execute), within this stream.
    /// Do not change transaction boundaries inside a managed transaction.
    pub async fn execute(&mut self, sql: &str, params: impl Args) -> Result<Exec> {
        let op = self.operation()?;
        let request = sql::run_text(op.handle, Some(op.scope()), sql, params);
        op.raw(request, sql::exec).await
    }

    /// Query a statement prepared on this stream's connection.
    pub async fn query_prepared<T: DeserializeOwned>(
        &mut self,
        statement: &Statement,
        params: impl Args,
    ) -> Result<Rows<T>> {
        let op = self.operation()?;
        statement.check_connection(op.handle)?;
        let request = statement.run(Some(op.scope()), params);
        op.raw(request, sql::rows).await
    }

    /// Execute a statement prepared on this stream's connection.
    pub async fn execute_prepared(
        &mut self,
        statement: &Statement,
        params: impl Args,
    ) -> Result<Exec> {
        let op = self.operation()?;
        statement.check_connection(op.handle)?;
        let request = statement.run(Some(op.scope()), params);
        op.raw(request, sql::exec).await
    }
}

// Borrow the dispatch handle separately from the mutable state. Install the
// failure state *before* polling: cancellation skips everything after await.
struct Operation<'a> {
    handle: &'a Handle,
    id: u64,
    generation: u64,
    state: &'a mut State,
}

impl Operation<'_> {
    const fn scope(&self) -> StreamScope {
        StreamScope { id: self.id, generation: Some(self.generation) }
    }

    async fn raw<T>(
        self,
        request: impl Future<Output = Result<Response>>,
        decode: impl FnOnce(&Response) -> Result<T>,
    ) -> Result<T> {
        let prior = *self.state;
        *self.state = State::Failed(self.generation);
        let result = request.await.and_then(|response| decode(&response));
        match &result {
            Ok(_) if prior == State::Idle => *self.state = State::Raw(self.generation),
            Ok(_) | Err(Error::Encode(_) | Error::InvalidInput(_)) => *self.state = prior,
            Err(_) => {}
        }
        result
    }

    async fn typed(self, task: impl Future<Output = Result<Response>>) -> Result<Response> {
        let prior = *self.state;
        if prior != State::Idle {
            *self.state = State::Failed(self.generation);
        }
        let result = task.await;
        if result.is_ok() || matches!(result, Err(Error::Encode(_) | Error::InvalidInput(_))) {
            *self.state = prior;
        }
        result
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        if let Some(generation) = self.state.pinned() {
            if self.handle.generation() != generation {
                return;
            }
            if let Ok(packet) =
                Request::new(request::ROLLBACK, self.handle.next_sync(), Some(self.id)).finish()
            {
                self.handle.fire(packet, Some(generation));
            }
        }
    }
}

impl fmt::Debug for Stream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Stream")
            .field("id", &self.id)
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

/// A typed space borrowed from a [`Stream`]. All requests use that stream's
/// id and connection generation. Release the borrow before committing.
pub struct StreamSpace<'a, T> {
    stream: &'a mut Stream,
    name: &'a str,
    _tuple: PhantomData<fn() -> T>,
}

impl<T> fmt::Debug for StreamSpace<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamSpace")
            .field("name", &self.name)
            .field("stream", &self.stream)
            .finish_non_exhaustive()
    }
}

impl<T> StreamSpace<'_, T> {
    async fn send(
        &mut self,
        build: impl for<'a> FnOnce(Dml<'a>) -> Result<(u64, Request)>,
    ) -> Result<Response> {
        let op = self.stream.operation()?;
        let dml = Dml { handle: op.handle, name: self.name, scope: Some(op.scope()) };
        let (sync, req) = build(dml)?;
        op.typed(dml.send(sync, req)).await
    }
}

impl<T: Serialize> StreamSpace<'_, T> {
    /// Insert a tuple on this stream.
    #[allow(clippy::future_not_send)]
    pub async fn insert(&mut self, tuple: &T) -> Result<()> {
        self.send(|dml| dml.write(request::INSERT, tuple)).await.map(drop)
    }

    /// Insert or replace a tuple on this stream.
    #[allow(clippy::future_not_send)]
    pub async fn replace(&mut self, tuple: &T) -> Result<()> {
        self.send(|dml| dml.write(request::REPLACE, tuple)).await.map(drop)
    }

    /// Insert a tuple or update the matching row on this stream.
    #[allow(clippy::future_not_send)]
    pub async fn upsert(&mut self, tuple: &T, ops: Update) -> Result<()> {
        self.send(|dml| dml.upsert(tuple, ops)).await.map(drop)
    }
}

impl<T: DeserializeOwned> StreamSpace<'_, T> {
    /// Look up a complete primary key on this stream.
    pub async fn get(&mut self, key: impl Key) -> Result<Option<T>> {
        let op = self.stream.operation()?;
        let dml = Dml { handle: op.handle, name: self.name, scope: Some(op.scope()) };
        one(op.typed(dml.get(key)).await?.data_bytes())
    }

    /// Select all rows matching a primary-key prefix, in index order.
    pub async fn select(&mut self, key: impl Key) -> Result<Vec<T>> {
        self.send(move |dml| {
            let (sync, req) = dml.request(request::SELECT)?;
            let req = req
                .uint(key::INDEX_ID, 0)
                .uint(key::ITERATOR, Iter::Eq.code())
                .uint(key::LIMIT, u64::from(u32::MAX))
                .array(key::KEY, &key)?;
            Ok((sync, req))
        })
        .await?
        .data()
    }

    /// Delete by primary key and return the previous row, if present.
    pub async fn delete(&mut self, key: impl Key) -> Result<Option<T>> {
        one(self.send(|dml| dml.delete(key)).await?.data_bytes())
    }

    /// Apply updates and return the matching row, if present.
    pub async fn update(&mut self, key: impl Key, ops: Update) -> Result<Option<T>> {
        one(self.send(|dml| dml.update(key, ops)).await?.data_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelled_commit_cannot_be_retried_or_treated_as_a_disconnect() {
        let mut state = State::Active(4);
        tokio::select! {
            biased;
            result = state.commit(4, std::future::pending()) => panic!("unexpected reply: {result:?}"),
            () = std::future::ready(()) => {}
        }
        for current in [4, 5] {
            assert!(matches!(state.generation(current), Err(Error::TransactionOutcomeUnknown)));
        }
    }

    #[tokio::test]
    async fn disconnect_during_commit_differs_from_a_preexisting_disconnect() {
        let mut committing = State::Active(4);
        let result = committing.commit(4, std::future::ready(Err(Error::Closed))).await;
        assert!(matches!(result, Err(Error::TransactionOutcomeUnknown)));
        for state in [State::Active(4), State::Raw(4), State::Failed(4)] {
            assert!(matches!(state.generation(5), Err(Error::Closed)));
        }
        assert!(matches!(State::Failed(4).generation(4), Err(Error::TransactionAborted)));
    }
}
