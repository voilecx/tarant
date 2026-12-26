//! The public surface: [`Client`] and the handles you reach through it.
//!
//! A [`Client`] is a cheap, cloneable handle onto one connection. From it you
//! reach a [`Space`] (typed CRUD over one space), a [`Stream`] (an ordered,
//! optionally transactional sequence of requests), and the bare
//! [`call`](Client::call) / [`eval`](Client::eval) escape hatches. Cloning a
//! `Client` shares the connection; it closes when the last handle is dropped.

mod arrow;
mod schema;
mod stream;

pub(crate) use schema::KeyCache;
pub use stream::{Stream, StreamSpace};

use std::sync::Arc;

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::codec::{Request, Response, to_msgpack_array};
use crate::connection::{Handle, Negotiated, PushStream};
use crate::error::{Error, Result};
use crate::iproto::{Feature, Isolation, Iter, ext, key, request};
use crate::options::ConnectOptions;
use crate::sql::{self, Exec, Rows, Statement};
use crate::tuple::{Args, Key, encode_array};
use crate::update::Update;
use crate::watcher::Watcher;

/// A connection to a Tarantool instance.
///
/// ```no_run
/// # use tarant::Client;
/// # async fn demo() -> tarant::Result<()> {
/// let client = Client::connect("tarantool://app:secret@127.0.0.1:3301").await?;
/// client.ping().await?;
/// # Ok(()) }
/// ```
///
/// The handle is `Clone` and `Send + Sync`; share one across tasks rather
/// than opening a connection per task. Requests on the same client are
/// pipelined over the single socket and answered concurrently.
#[derive(Clone)]
pub struct Client {
    handle: Handle,
}

impl Client {
    /// Connect using a `tarantool://[user[:password]@]host[:port]` URL.
    ///
    /// Resolves once the TCP connection, protocol negotiation and
    /// authentication have all succeeded. A failure here is a real
    /// misconfiguration — wrong address, wrong password — and is returned;
    /// only *later* drops are retried, per the reconnect policy.
    pub async fn connect(url: &str) -> Result<Self> {
        Self::with_options(url.parse()?).await
    }

    /// Connect with explicit [`ConnectOptions`].
    pub async fn with_options(options: ConnectOptions) -> Result<Self> {
        let handle = Handle::connect(options).await?;
        Ok(Self { handle })
    }

    /// A typed handle to the space named `name`.
    ///
    /// `T` is the tuple type: what [`insert`](Space::insert) takes and what
    /// [`select`](Space::select) returns. Nothing is sent here — the space is
    /// addressed by name on each request (Tarantool 3.0+). Only exact
    /// [`get`](Space::get) lookups need primary-key metadata.
    pub fn space<T>(&self, name: impl AsRef<str>) -> Space<T> {
        Space {
            handle: self.handle.clone(),
            name: Arc::from(name.as_ref()),
            _tuple: std::marker::PhantomData,
        }
    }

    /// Call the stored function `name` with `args`, decoding its return as `R`.
    ///
    /// Arguments follow the [`Args`] rules: `()` for none, a tuple for
    /// several, a scalar for one. `R` decodes the entire return list:
    /// `(T,)` for one value, `(T, U)` for two, `[tarant::Value; 0]` for none.
    /// Use `serde::de::IgnoredAny` to discard the list.
    ///
    /// ```no_run
    /// # use tarant::Client;
    /// # async fn demo(client: Client) -> tarant::Result<()> {
    /// let (sum,): (i64,) = client.call("add", (2, 3)).await?;
    /// let (min, max): (i64, i64) = client.call("bounds", ()).await?;
    /// # Ok(()) }
    /// ```
    pub async fn call<R: DeserializeOwned>(&self, name: &str, args: impl Args) -> Result<R> {
        let sync = self.handle.next_sync();
        let packet = Request::new(request::CALL, sync, None)
            .str(key::FUNCTION_NAME, name)
            .array(key::TUPLE, &args)?
            .finish()?;
        self.handle.request(sync, packet).await?.data()
    }

    /// Call a stored function that returns exactly one value, not a return list.
    /// Use `Option<T>` for a single Lua `nil`; zero or multiple values are errors.
    pub async fn call_one<T: DeserializeOwned>(&self, name: &str, args: impl Args) -> Result<T> {
        let (value,) = self.call(name, args).await?;
        Ok(value)
    }

    /// Evaluate Lua with `args`, decoding the return list as for [`call`](Self::call).
    ///
    /// Requires the `guest` user to have `execute` on `universe`, or an
    /// authenticated user with the same. Prefer [`call`](Self::call) for
    /// anything that has a home in a stored function.
    pub async fn eval<R: DeserializeOwned>(&self, expr: &str, args: impl Args) -> Result<R> {
        let sync = self.handle.next_sync();
        let packet = Request::new(request::EVAL, sync, None)
            .str(key::EXPR, expr)
            .array(key::TUPLE, &args)?
            .finish()?;
        self.handle.request(sync, packet).await?.data()
    }

    /// Evaluate Lua that returns exactly one value. Like [`Self::call_one`],
    /// this rejects an empty return list and does not discard extra results.
    pub async fn eval_one<T: DeserializeOwned>(&self, expr: &str, args: impl Args) -> Result<T> {
        let (value,) = self.eval(expr, args).await?;
        Ok(value)
    }

    /// Call a stored function that streams results with `box.session.push()`.
    ///
    /// Each pushed value arrives through [`PushCall::next_push`] as the
    /// function runs; [`PushCall::finish`] then yields its return value as
    /// `R`. Deprecated on the server since 3.0 — new code should prefer
    /// [`watch`](Self::watch) — but still supported.
    ///
    /// ```no_run
    /// # use tarant::Client;
    /// # async fn demo(client: Client) -> tarant::Result<()> {
    /// let mut job = client.call_with_pushes::<(u64,)>("reindex", ("users",)).await?;
    /// while let Some(progress) = job.next_push::<u8>().await? {
    ///     println!("{progress}%");
    /// }
    /// let (rows,) = job.finish().await?;
    /// # Ok(()) }
    /// ```
    pub async fn call_with_pushes<R: DeserializeOwned>(
        &self,
        name: &str,
        args: impl Args,
    ) -> Result<PushCall<R>> {
        let sync = self.handle.next_sync();
        let packet = Request::new(request::CALL, sync, None)
            .str(key::FUNCTION_NAME, name)
            .array(key::TUPLE, &args)?
            .finish()?;
        PushCall::start(&self.handle, sync, packet).await
    }

    /// [`eval`](Self::eval) for an expression that uses `box.session.push()`.
    pub async fn eval_with_pushes<R: DeserializeOwned>(
        &self,
        expr: &str,
        args: impl Args,
    ) -> Result<PushCall<R>> {
        let sync = self.handle.next_sync();
        let packet = Request::new(request::EVAL, sync, None)
            .str(key::EXPR, expr)
            .array(key::TUPLE, &args)?
            .finish()?;
        PushCall::start(&self.handle, sync, packet).await
    }

    /// Run an SQL statement that returns rows, decoding each as `T`.
    ///
    /// Plain parameters bind by their absolute one-based list position;
    /// [`Named`](sql::Named) parameters bind by name. Use
    /// [`execute`](Self::execute) for statements that change data.
    ///
    /// ```no_run
    /// # use tarant::Client;
    /// # async fn demo(client: Client) -> tarant::Result<()> {
    /// let adults = client
    ///     .query::<(u64, String)>("SELECT id, name FROM users WHERE age >= ?", 18)
    ///     .await?;
    /// for (id, name) in &adults.rows {
    ///     println!("{id}: {name}");
    /// }
    /// assert!(adults.columns[1].name.eq_ignore_ascii_case("name"));
    /// # Ok(()) }
    /// ```
    pub async fn query<T: DeserializeOwned>(
        &self,
        sql: &str,
        params: impl Args,
    ) -> Result<Rows<T>> {
        sql::rows(&sql::run_text(&self.handle, None, sql, params).await?)
    }

    /// Run an SQL statement for its effect, reporting the rows it changed.
    ///
    /// ```no_run
    /// # use tarant::Client;
    /// # async fn demo(client: Client) -> tarant::Result<()> {
    /// let done = client.execute("DELETE FROM sessions WHERE expires < ?", 1_700_000_000u64).await?;
    /// println!("expired {} sessions", done.row_count);
    /// # Ok(()) }
    /// ```
    pub async fn execute(&self, sql: &str, params: impl Args) -> Result<Exec> {
        sql::exec(&sql::run_text(&self.handle, None, sql, params).await?)
    }

    /// Parse an SQL statement once, to run it many times with different parameters.
    ///
    /// ```no_run
    /// # use tarant::Client;
    /// # async fn demo(client: Client) -> tarant::Result<()> {
    /// let insert = client.prepare("INSERT INTO events (kind, payload) VALUES (?, ?)").await?;
    /// for kind in ["start", "stop"] {
    ///     insert.execute((kind, "{}")).await?;
    /// }
    /// # Ok(()) }
    /// ```
    pub async fn prepare(&self, sql: &str) -> Result<Statement> {
        Statement::prepare(self.handle.clone(), sql.to_owned()).await
    }

    /// Round-trip a `ping`. Cheap; useful as a liveness probe.
    pub async fn ping(&self) -> Result<()> {
        let sync = self.handle.next_sync();
        let packet = Request::new(request::PING, sync, None).finish()?;
        self.handle.request(sync, packet).await.map(drop)
    }

    /// Open a stream: a sequence of requests the server runs strictly in order.
    ///
    /// A stream is the unit of interactive transactions — see
    /// [`Stream::begin`]. Even without a transaction it guarantees the server
    /// finishes one request before starting the next, which plain pipelining
    /// does not.
    pub fn stream(&self) -> Stream {
        Stream::new(self.handle.clone())
    }

    /// Subscribe to a broadcast key set with `box.broadcast()`.
    ///
    /// The returned [`Watcher`] yields the current value immediately and then
    /// every change, coalescing missed updates to the latest. Requires the
    /// server to support watchers (Tarantool 2.10+).
    pub async fn watch(&self, key: impl Into<String>) -> Result<Watcher> {
        if !self.handle.supports(Feature::Watchers) {
            return Err(Error::Unsupported("watchers (server is older than 2.10)"));
        }
        Watcher::subscribe(self.handle.clone(), key.into()).await
    }

    /// Read a broadcast key once, without subscribing (Tarantool 3.0+).
    ///
    /// `None` means the key is absent. `R` decodes the value itself, not
    /// its surrounding protocol array. Use `Option<T>` for a nullable value.
    pub async fn watch_once<R: DeserializeOwned>(&self, key: &str) -> Result<Option<R>> {
        if !self.handle.supports(Feature::WatchOnce) {
            return Err(Error::Unsupported("watch_once (server is older than 3.0)"));
        }
        let sync = self.handle.next_sync();
        let packet =
            Request::new(request::WATCH_ONCE, sync, None).str(key::EVENT_KEY, key).finish()?;
        one(self.handle.request(sync, packet).await?.data_bytes())
    }

    /// What the handshake negotiated: server version, protocol version, features.
    ///
    /// A snapshot of the *first* handshake; a reconnect may negotiate a
    /// different feature set, which [`ServerInfo::supports`] does not
    /// reflect.
    pub fn server_info(&self) -> ServerInfo<'_> {
        ServerInfo { negotiated: self.handle.negotiated() }
    }

    /// Highest schema version observed on the current link, zero until known.
    /// Versions can repeat after reconnect. Use [`schema_token`](Self::schema_token)
    /// for cache invalidation.
    pub fn schema_version(&self) -> u64 {
        self.schema_token().version
    }

    /// The current connection generation and its observed schema version.
    pub fn schema_token(&self) -> crate::SchemaToken {
        self.handle.schema_token()
    }

    /// Close the connection, letting in-flight requests finish first.
    ///
    /// Idempotent, and not required — dropping the last handle also closes
    /// the connection. Call it when you want to await a clean shutdown.
    pub async fn close(&self) {
        self.handle.close().await;
    }
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("server", &self.handle.negotiated().server_version)
            .finish_non_exhaustive()
    }
}

/// What the server told us about itself during the handshake.
#[derive(Debug, Clone, Copy)]
pub struct ServerInfo<'a> {
    negotiated: &'a Negotiated,
}

impl ServerInfo<'_> {
    /// The server's version string, e.g. `"3.8.0"`.
    pub fn version(&self) -> &str {
        &self.negotiated.server_version
    }

    /// The iproto protocol version the server advertised (0 if pre-2.10).
    pub const fn protocol_version(&self) -> u64 {
        self.negotiated.protocol_version
    }

    /// Whether the server negotiated `feature`.
    pub fn supports(&self, feature: Feature) -> bool {
        self.negotiated.features.contains(&feature)
    }
}

/// A running call whose function pushes values before it returns.
///
/// Made by [`Client::call_with_pushes`] and [`Client::eval_with_pushes`].
/// Read the pushes with [`next_push`](Self::next_push) until it yields
/// `None`, then take the return value with [`finish`](Self::finish).
/// Finishing early drops the pushes not yet read.
///
/// Pushes buffer up to 1024 unread chunks; a consumer slower than that
/// fails the request rather than growing memory without bound.
#[must_use = "the call has started; read pushes and finish to observe the result"]
pub struct PushCall<R> {
    stream: PushStream,
    _return: std::marker::PhantomData<fn() -> R>,
}

impl<R: DeserializeOwned> PushCall<R> {
    async fn start(handle: &Handle, sync: u64, packet: Bytes) -> Result<Self> {
        let stream = handle.request_with_pushes(sync, packet).await?;
        Ok(Self { stream, _return: std::marker::PhantomData })
    }

    /// The next pushed value decoded as `P`, or `None` once the function has returned.
    pub async fn next_push<P: DeserializeOwned>(&mut self) -> Result<Option<P>> {
        let Some(bytes) = self.stream.next().await? else {
            return Ok(None);
        };
        let value = one(&bytes)?.ok_or_else(|| Error::protocol("missing pushed value"))?;
        Ok(Some(value))
    }

    /// Wait for the function to return, decoding its result as `R`.
    pub async fn finish(self) -> Result<R> {
        self.stream.finish().await?.data()
    }
}

impl<R> std::fmt::Debug for PushCall<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PushCall").finish_non_exhaustive()
    }
}

/// Unwrap the zero-or-one-element DATA envelope, preserving a nested nil or array.
fn one<T: DeserializeOwned>(mut data: &[u8]) -> Result<Option<T>> {
    match rmp::decode::read_array_len(&mut data) {
        Ok(0) if data.is_empty() => Ok(None),
        Ok(1) => {
            let mut decoder = rmp_serde::Deserializer::new(data);
            let value = T::deserialize(&mut decoder).map_err(Error::decode)?;
            if !decoder.get_ref().is_empty() {
                return Err(Error::protocol("trailing bytes after DATA"));
            }
            Ok(Some(value))
        }
        _ => Err(Error::protocol("expected zero or one element in DATA")),
    }
}

/// A tuple in its original `MessagePack` encoding, including the array header.
///
/// [`Select::raw`] and [`Space::get_raw`] preserve even non-UTF-8 strings,
/// which can become binary fields when round-tripped through [`crate::Value`].
/// A returned tuple shares the response buffer with the other rows. A raw
/// array can also serve as a complete [`Key`] or [`Args`] list.
///
/// ```no_run
/// # use tarant::{Client, RawTuple};
/// # async fn copy(client: Client) -> tarant::Result<()> {
/// let source = client.space::<RawTuple>("source");
/// let target = client.space::<RawTuple>("target");
/// for row in source.select(()).limit(100).raw().await? {
///     target.replace_raw(&row).await?;
/// }
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RawTuple(Bytes);

impl RawTuple {
    /// Accept exactly one complete `MessagePack` array, without decoding fields.
    pub fn from_bytes(bytes: impl Into<Bytes>) -> Result<Self> {
        let bytes = bytes.into();
        if !matches!(bytes.first(), Some(0x90..=0x9f | 0xdc | 0xdd))
            || crate::msgpack::value_len(&bytes).ok() != Some(bytes.len())
        {
            return Err(Error::InvalidInput("expected a single MessagePack tuple"));
        }
        Ok(Self(bytes))
    }

    /// The complete encoded tuple, ready for [`Space::insert_raw`] or [`Space::replace_raw`].
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl crate::tuple::ArrayLike for RawTuple {
    fn encode(&self, buf: &mut Vec<u8>) -> Result<()> {
        buf.extend_from_slice(self.as_bytes());
        Ok(())
    }
}

/// The same wire operations serve standalone and stream-bound space handles.
#[derive(Clone, Copy)]
struct Dml<'a> {
    handle: &'a Handle,
    name: &'a str,
    scope: Option<sql::StreamScope>,
}

fn check_names(handle: &Handle) -> Result<()> {
    if handle.supports(Feature::SpaceAndIndexNames) {
        Ok(())
    } else {
        Err(Error::Unsupported("spaces addressed by name (server is older than 3.0)"))
    }
}

impl Dml<'_> {
    fn request(self, ty: u64) -> Result<(u64, Request)> {
        check_names(self.handle)?;
        let sync = self.handle.next_sync();
        let req = Request::new(ty, sync, self.scope.map(|s| s.id)).str(key::SPACE_NAME, self.name);
        Ok((sync, req))
    }

    async fn send(self, sync: u64, req: Request) -> Result<Response> {
        self.handle.request_in(sync, req.finish()?, self.scope.and_then(|s| s.generation)).await
    }

    fn write<T: Serialize>(self, ty: u64, tuple: &T) -> Result<(u64, Request)> {
        let (sync, req) = self.request(ty)?;
        Ok((sync, req.serialized(key::TUPLE, tuple, true)?))
    }

    fn upsert<T: Serialize>(self, tuple: &T, ops: Update) -> Result<(u64, Request)> {
        let (sync, req) = self.write(request::UPSERT, tuple)?;
        Ok((sync, req.uint(key::INDEX_BASE, 1).raw_array(key::OPS, ops.into_ops()?)))
    }

    fn delete(self, key: impl Key) -> Result<(u64, Request)> {
        let (sync, req) = self.request(request::DELETE)?;
        Ok((sync, req.uint(key::INDEX_ID, 0).array(key::KEY, &key)?))
    }

    fn update(self, key: impl Key, ops: Update) -> Result<(u64, Request)> {
        let (sync, req) = self.request(request::UPDATE)?;
        let req = req
            .uint(key::INDEX_ID, 0)
            .uint(key::INDEX_BASE, 1)
            .array(key::KEY, &key)?
            .raw_array(key::TUPLE, ops.into_ops()?);
        Ok((sync, req))
    }
}

/// Typed CRUD over one space, addressed by name.
///
/// `T` is the tuple type. It is used as the argument to writes and the
/// element type of reads, through `serde` — a struct with named fields, a
/// plain tuple, or [`Value`](crate::Value) when the shape is dynamic.
/// See [`RawTuple`] for byte-preserving reads and writes.
pub struct Space<T> {
    handle: Handle,
    name: Arc<str>,
    _tuple: std::marker::PhantomData<fn() -> T>,
}

impl<T> Clone for Space<T> {
    fn clone(&self) -> Self {
        Self {
            handle: self.handle.clone(),
            name: Arc::clone(&self.name),
            _tuple: std::marker::PhantomData,
        }
    }
}

impl<T> Space<T> {
    fn dml(&self) -> Dml<'_> {
        Dml { handle: &self.handle, name: &self.name, scope: None }
    }
    /// Address a secondary index of this space by name for a [`select`](Index::select).
    ///
    /// The primary index is reached through the `Space` methods directly;
    /// this is for the others.
    pub fn index(&self, name: impl AsRef<str>) -> Index<T> {
        Index {
            handle: self.handle.clone(),
            space: Arc::clone(&self.name),
            reference: IndexRef::Name(Arc::from(name.as_ref())),
            _tuple: std::marker::PhantomData,
        }
    }

    /// Start a select over the primary index. See [`Select`].
    ///
    /// ```no_run
    /// # use tarant::{Client, Iter};
    /// # #[derive(serde::Deserialize)] struct User;
    /// # async fn demo(client: Client) -> tarant::Result<()> {
    /// let users = client.space::<User>("users");
    /// let page: Vec<User> = users.select(()).iterator(Iter::All).limit(50).await?;
    /// # Ok(()) }
    /// ```
    pub fn select(&self, key: impl Key) -> Select<T> {
        Select::new(self.handle.clone(), Arc::clone(&self.name), IndexRef::Id(0), key)
    }

    /// Insert one Arrow record batch in an IPC stream, in a single request.
    ///
    /// Use an Arrow-enabled server and an engine supporting Arrow inserts;
    /// negotiating [`Feature::InsertArrow`] alone is not sufficient (ordinary
    /// memtx and vinyl spaces do not support them). The IPC schema must match
    /// the space. Multiple batches are rejected rather than silently losing
    /// rows on servers which read only the first batch.
    pub async fn insert_arrow(&self, ipc: &[u8]) -> Result<()> {
        let dml = self.dml();
        let (sync, req) = dml.request(request::INSERT_ARROW)?;
        if !self.handle.supports(Feature::InsertArrow) {
            return Err(Error::Unsupported("Arrow insert"));
        }
        arrow::check_batch(ipc)?;
        dml.send(sync, req.ext(key::ARROW, ext::ARROW, ipc)?).await.map(drop)
    }

    /// Fetch the exact primary key without re-encoding the returned tuple.
    pub async fn get_raw(&self, key: impl Key) -> Result<Option<RawTuple>> {
        Ok(self.dml().get(key).await?.into_raw_one()?.map(RawTuple))
    }

    /// Insert a tuple with its original field encodings.
    pub async fn insert_raw(&self, tuple: &RawTuple) -> Result<()> {
        self.write_raw(request::INSERT, tuple).await
    }

    /// Replace a tuple with its original field encodings.
    pub async fn replace_raw(&self, tuple: &RawTuple) -> Result<()> {
        self.write_raw(request::REPLACE, tuple).await
    }

    async fn write_raw(&self, ty: u64, tuple: &RawTuple) -> Result<()> {
        let dml = self.dml();
        let (sync, req) = dml.request(ty)?;
        dml.send(sync, req.raw(key::TUPLE, tuple.as_bytes())).await.map(drop)
    }
}

impl<T: Serialize> Space<T> {
    /// Insert `tuple`. Fails with [`crate::ErrorCode::TUPLE_FOUND`] for a duplicate key.
    #[allow(clippy::future_not_send)]
    pub async fn insert(&self, tuple: &T) -> Result<()> {
        let dml = self.dml();
        let (sync, req) = dml.write(request::INSERT, tuple)?;
        dml.send(sync, req).await.map(drop)
    }

    /// Insert `tuple`, or overwrite the one with the same primary key.
    #[allow(clippy::future_not_send)]
    pub async fn replace(&self, tuple: &T) -> Result<()> {
        let dml = self.dml();
        let (sync, req) = dml.write(request::REPLACE, tuple)?;
        dml.send(sync, req).await.map(drop)
    }

    /// Insert `tuple`, or apply `ops` if its primary key already exists.
    /// Upsert never returns the tuple and never reports a missing row.
    #[allow(clippy::future_not_send)]
    pub async fn upsert(&self, tuple: &T, ops: Update) -> Result<()> {
        let dml = self.dml();
        let (sync, req) = dml.upsert(tuple, ops)?;
        dml.send(sync, req).await.map(drop)
    }
}

impl<T: DeserializeOwned> Space<T> {
    /// Fetch the tuple whose primary key equals `key`, if any.
    ///
    /// `key` must include every primary-key part. For prefix lookups use
    /// [`select`](Self::select). Key arity is cached per connection and
    /// schema version using the public `_vspace` and `_vindex` views.
    /// Reads need only `Deserialize` on `T` —
    /// a type that cannot serialise can still be fetched:
    ///
    /// ```no_run
    /// # use tarant::Client;
    /// // `Deserialize` only: `insert` is unavailable, `get` works.
    /// #[derive(serde::Deserialize)]
    /// struct Row {
    ///     id: u64,
    /// }
    /// # async fn demo(client: Client) -> tarant::Result<()> {
    /// let rows = client.space::<Row>("rows");
    /// let row: Option<Row> = rows.get(1u64).await?;
    /// # Ok(()) }
    /// ```
    pub async fn get(&self, key: impl Key) -> Result<Option<T>> {
        one(self.dml().get(key).await?.data_bytes())
    }

    /// Delete the tuple with primary key `key`, returning it if it existed.
    pub async fn delete(&self, key: impl Key) -> Result<Option<T>> {
        let dml = self.dml();
        let (sync, req) = dml.delete(key)?;
        one(dml.send(sync, req).await?.data_bytes())
    }

    /// Apply `ops` to the tuple with primary key `key`, returning the result.
    ///
    /// Returns `Ok(None)` if no tuple matched. See [`Update`] for the operations.
    pub async fn update(&self, key: impl Key, ops: Update) -> Result<Option<T>> {
        let dml = self.dml();
        let (sync, req) = dml.update(key, ops)?;
        one(dml.send(sync, req).await?.data_bytes())
    }
}

impl<T> std::fmt::Debug for Space<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Space").field("name", &self.name).finish_non_exhaustive()
    }
}

/// A secondary index, reached with [`Space::index`].
pub struct Index<T> {
    handle: Handle,
    space: Arc<str>,
    reference: IndexRef,
    _tuple: std::marker::PhantomData<fn() -> T>,
}

impl<T> Clone for Index<T> {
    fn clone(&self) -> Self {
        Self {
            handle: self.handle.clone(),
            space: Arc::clone(&self.space),
            reference: self.reference.clone(),
            _tuple: std::marker::PhantomData,
        }
    }
}

impl<T> Index<T> {
    /// Start a select over this index. See [`Select`].
    pub fn select(&self, key: impl Key) -> Select<T> {
        Select::new(self.handle.clone(), Arc::clone(&self.space), self.reference.clone(), key)
    }
}

impl<T> std::fmt::Debug for Index<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Index")
            .field("space", &self.space)
            .field("index", &self.reference)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug)]
enum IndexRef {
    Id(u64),
    Name(Arc<str>),
}

/// A select in the making.
///
/// Set the iterator, limit and offset, then `.await` it — [`Select`]
/// implements [`IntoFuture`](std::future::IntoFuture), so there is no
/// `.execute()` to remember. The default is `Iter::Eq` with no limit.
///
/// ```no_run
/// # use tarant::{Client, Iter};
/// # #[derive(serde::Deserialize)] struct Event;
/// # async fn demo(client: Client) -> tarant::Result<()> {
/// let events = client.space::<Event>("events");
/// let recent: Vec<Event> = events
///     .index("ts")
///     .select(1_700_000_000u64)
///     .iterator(Iter::Ge)
///     .limit(100)
///     .await?;
/// # Ok(()) }
/// ```
#[must_use = "a Select does nothing until awaited"]
pub struct Select<T> {
    handle: Handle,
    space: Arc<str>,
    index: IndexRef,
    key: Result<Vec<u8>>,
    iter: Iter,
    limit: Option<u64>,
    offset: u64,
    after: Option<After>,
    fetch_position: bool,
    _tuple: std::marker::PhantomData<fn() -> T>,
}

impl<T> Select<T> {
    fn new(handle: Handle, space: Arc<str>, index: IndexRef, key: impl Key) -> Self {
        Self {
            handle,
            space,
            index,
            key: encode_array(&key),
            iter: Iter::Eq,
            limit: None,
            offset: 0,
            after: None,
            fetch_position: false,
            _tuple: std::marker::PhantomData,
        }
    }

    /// Choose how the index is walked. Default [`Iter::Eq`].
    pub const fn iterator(mut self, iter: Iter) -> Self {
        self.iter = iter;
        self
    }

    /// Return at most `limit` tuples. Default: no limit. Must fit in `u32`.
    pub const fn limit(mut self, limit: u64) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Skip the first `offset` matches. Default 0. Must fit in `u32`.
    pub const fn offset(mut self, offset: u64) -> Self {
        self.offset = offset;
        self
    }

    /// Resume after the position returned by a previous [`page`](Self::page).
    ///
    /// Unlike an offset, the cursor names a position in index order. Reuse
    /// it with the same space, index, iterator and key. It is not a snapshot:
    /// concurrent changes to sort keys can repeat or skip rows.
    pub fn after(mut self, position: impl Into<String>) -> Self {
        self.after = Some(After::Position(position.into()));
        self
    }

    /// Resume after `tuple`, a whole tuple of the space rather than a cursor.
    ///
    /// The same caveats as [`after`](Self::after) apply when the caller
    /// keeps the last row rather than the position token. The two are
    /// exclusive; the last one set wins.
    pub fn after_tuple<U: Serialize + ?Sized>(mut self, tuple: &U) -> Self {
        self.after = Some(After::Tuple(to_msgpack_array(tuple)));
        self
    }

    /// Run the select and return the rows together with a cursor.
    ///
    /// ```no_run
    /// # use tarant::{Client, Iter};
    /// # #[derive(serde::Deserialize)] struct Event;
    /// # async fn demo(client: Client) -> tarant::Result<()> {
    /// let events = client.space::<Event>("events");
    /// let mut cursor: Option<String> = None;
    /// loop {
    ///     let mut select = events.select(()).iterator(Iter::All).limit(500);
    ///     if let Some(position) = cursor {
    ///         select = select.after(position);
    ///     }
    ///     let page = select.page().await?;
    ///     if page.rows.is_empty() {
    ///         break;
    ///     }
    ///     // ... process page.rows ...
    ///     cursor = page.position;
    ///     if cursor.is_none() {
    ///         break;
    ///     }
    /// }
    /// # Ok(()) }
    /// ```
    pub const fn page(mut self) -> Paged<T> {
        self.fetch_position = true;
        Paged(self)
    }

    /// Fetch at most the first matching tuple in the requested index order.
    ///
    /// Unlike [`Space::get`], this accepts key prefixes and secondary indexes.
    /// Preserves the offset, cursor and a zero limit. No result vector is built.
    pub async fn first(self) -> Result<Option<T>>
    where
        T: DeserializeOwned,
    {
        let (handle, sync, packet) = self.build_capped(1)?;
        one(handle.request(sync, packet).await?.data_bytes())
    }

    /// Like [`Self::first`], but retain the tuple's original `MessagePack` bytes.
    /// Supports secondary indexes and prefixes without requiring `T: Deserialize`.
    pub async fn first_raw(self) -> Result<Option<RawTuple>> {
        let (handle, sync, packet) = self.build_capped(1)?;
        Ok(handle.request(sync, packet).await?.into_raw_one()?.map(RawTuple))
    }

    /// Execute the select without decoding or re-encoding the tuples.
    pub async fn raw(self) -> Result<Vec<RawTuple>> {
        let (handle, sync, packet) = self.build()?;
        let rows = handle.request(sync, packet).await?.into_raw_rows()?;
        Ok(rows.into_iter().map(RawTuple).collect())
    }

    fn build(self) -> Result<(Handle, u64, Bytes)> {
        self.build_capped(u32::MAX)
    }

    fn build_capped(self, cap: u32) -> Result<(Handle, u64, Bytes)> {
        check_names(&self.handle)?;
        if (self.after.is_some() || self.fetch_position)
            && !self.handle.supports(Feature::Pagination)
        {
            return Err(Error::Unsupported("cursor pagination (server is older than 2.11)"));
        }
        let limit = self.limit.unwrap_or_else(|| u64::from(u32::MAX));
        if u32::try_from(limit).is_err() || u32::try_from(self.offset).is_err() {
            return Err(Error::InvalidInput("select limit and offset must fit in u32"));
        }
        let sync = self.handle.next_sync();
        let mut req = Request::new(request::SELECT, sync, None);
        req = match &self.index {
            IndexRef::Id(id) => req.str(key::SPACE_NAME, &self.space).uint(key::INDEX_ID, *id),
            IndexRef::Name(name) => {
                req.str(key::SPACE_NAME, &self.space).str(key::INDEX_NAME, name)
            }
        };
        req = req.uint(key::ITERATOR, self.iter.code());
        if self.offset > 0 {
            req = req.uint(key::OFFSET, self.offset);
        }
        req = req.uint(key::LIMIT, limit.min(u64::from(cap)));
        match self.after {
            Some(After::Position(position)) => req = req.str(key::AFTER_POSITION, &position),
            Some(After::Tuple(tuple)) => req = req.raw(key::AFTER_TUPLE, &tuple?),
            None => {}
        }
        if self.fetch_position {
            req = req.bool(key::FETCH_POSITION, true);
        }
        req = if self.iter == Iter::All {
            req.array(key::KEY, &())?
        } else {
            req.raw(key::KEY, &self.key?)
        };
        Ok((self.handle, sync, req.finish()?))
    }
}

/// Where a paginated select resumes from.
#[derive(Debug)]
enum After {
    Position(String),
    Tuple(Result<Vec<u8>>),
}

/// One page of a [`Select::page`] walk: the rows, and where to resume.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Page<T> {
    /// The tuples this page returned, in index order.
    pub rows: Vec<T>,
    /// Cursor to hand to [`Select::after`] for the next page.
    ///
    /// A token marks the last returned position, not a promise that more
    /// rows exist. Stop on an absent token or an empty page.
    pub position: Option<String>,
}

/// A [`Select`] that will return a [`Page`]. Await it.
#[must_use = "a Paged select does nothing until awaited"]
pub struct Paged<T>(Select<T>);

impl<T> std::fmt::Debug for Paged<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Paged").field(&self.0).finish()
    }
}

impl<T: DeserializeOwned> std::future::IntoFuture for Paged<T> {
    type Output = Result<Page<T>>;
    type IntoFuture = std::pin::Pin<Box<dyn Future<Output = Self::Output> + Send>>;

    fn into_future(self) -> Self::IntoFuture {
        let request = self.0.build();
        Box::pin(async move {
            let (handle, sync, packet) = request?;
            let mut response = handle.request(sync, packet).await?;
            let position = response.take_position();
            Ok(Page { rows: response.data()?, position })
        })
    }
}

impl<T: DeserializeOwned> std::future::IntoFuture for Select<T> {
    type Output = Result<Vec<T>>;
    type IntoFuture = std::pin::Pin<Box<dyn Future<Output = Self::Output> + Send>>;

    fn into_future(self) -> Self::IntoFuture {
        let request = self.build();
        Box::pin(async move {
            let (handle, sync, packet) = request?;
            handle.request(sync, packet).await?.data()
        })
    }
}

impl<T> std::fmt::Debug for Select<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Select")
            .field("space", &self.space)
            .field("index", &self.index)
            .field("iter", &self.iter)
            .field("limit", &self.limit)
            .field("offset", &self.offset)
            .field("after", &self.after)
            .finish_non_exhaustive()
    }
}

/// How a transaction behaves: isolation, and how long the server waits.
///
/// `Isolation` converts into this, so [`Stream::begin`] takes either.
#[derive(Debug, Clone, Copy, Default)]
#[must_use = "TxOptions does nothing until passed to `begin`"]
pub struct TxOptions {
    isolation: Isolation,
    timeout: Option<std::time::Duration>,
    synchronous: bool,
}

impl TxOptions {
    /// Server defaults: `box.cfg.txn_isolation`, and `box.cfg.txn_timeout`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the isolation level.
    pub const fn isolation(mut self, isolation: Isolation) -> Self {
        self.isolation = isolation;
        self
    }

    /// Ask the server to abort the transaction after `timeout`.
    /// [`Stream::begin`] rejects zero, which would otherwise mean no override.
    pub const fn timeout(mut self, timeout: std::time::Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Commit only once a quorum of replicas has confirmed the transaction
    /// (Tarantool 3.2+), whether or not the spaces it touches are synchronous.
    ///
    /// The instance must own the synchronous replication queue, even on a
    /// standalone server. Fully local writes cannot be made synchronous.
    pub const fn synchronous(mut self) -> Self {
        self.synchronous = true;
        self
    }
}

impl From<Isolation> for TxOptions {
    fn from(isolation: Isolation) -> Self {
        Self::new().isolation(isolation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_distinguishes_absence_nil_and_array_values() {
        assert_eq!(one::<u64>(&[0x90]).unwrap(), None);
        assert_eq!(one::<Option<u64>>(&[0x91, 0xc0]).unwrap(), Some(None));
        assert_eq!(one::<(u8,)>(&[0xdd, 0, 0, 0, 1, 0x91, 3]).unwrap(), Some((3,)));
        assert!(one::<u64>(&[0x92, 1, 2]).is_err());
        assert!(one::<u64>(&[0x91, 1, 2]).is_err());
    }

    #[test]
    fn raw_tuple_preserves_str_and_bin_markers_and_rejects_trailing_data() {
        let bytes = [0x92, 0xa1, 0xff, 0xc4, 1, 0xff];
        let tuple = RawTuple::from_bytes(bytes.to_vec()).unwrap();
        assert_eq!(encode_array(&tuple).unwrap(), bytes);
        assert!(RawTuple::from_bytes(vec![0x91]).is_err());
        assert!(RawTuple::from_bytes(vec![0x90, 0x90]).is_err());
        assert!(RawTuple::from_bytes(vec![0x80]).is_err());
    }
}
