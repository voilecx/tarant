//! An async [Tarantool](https://www.tarantool.io) client that speaks the
//! binary protocol natively, is typed end to end, and stays out of your way.
//!
//! ```no_run
//! use serde::{Deserialize, Serialize};
//! use tarant::{Client, Iter, Update};
//!
//! #[derive(Serialize, Deserialize)]
//! struct User {
//!     id: u64,
//!     name: String,
//!     age: u32,
//! }
//!
//! # async fn demo() -> tarant::Result<()> {
//! let client = Client::connect("tarantool://app:secret@127.0.0.1:3301").await?;
//! let users = client.space::<User>("users");
//!
//! users.insert(&User { id: 1, name: "ann".into(), age: 30 }).await?;
//!
//! let ann: Option<User> = users.get(1).await?;
//! let adults: Vec<User> = users.index("age").select(18).iterator(Iter::Ge).limit(100).await?;
//!
//! users.update(1, Update::new().set(3, 31)).await?;
//! # Ok(()) }
//! ```
//!
//! # How it fits together
//!
//! * **One connection, many requests.** A [`Client`] is a cheap handle onto a
//!   background task that owns the socket. Requests are pipelined and matched
//!   to replies by their `sync`. Bounded queues apply backpressure under load.
//!   Cloning a `Client` shares that connection.
//! * **Types at the boundary.** A tuple is anything `serde` turns into a
//!   `MessagePack` array: a struct, a tuple, a `Vec`. Keys ([`Key`]), call
//!   arguments ([`Args`]) and field operations ([`Update`]) use typed builders;
//!   the server validates field types against the space format.
//! * **Errors you can branch on.** A server rejection arrives as
//!   [`ServerError`] carrying the numeric [`ErrorCode`] and the full error
//!   stack — match on `ErrorCode::TUPLE_FOUND`, never on a message string.
//! * **Reconnects that keep their promises.** A dropped link is re-established
//!   with backoff, the handshake replayed and every [`Watcher`] re-subscribed.
//!   Requests that were in flight fail with [`Error::Closed`], because the
//!   client cannot know whether the server ran them.
//! * **Nothing unsafe, nothing hidden.** `#![forbid(unsafe_code)]`, every
//!   public item documented, no panics on user input.
//!
//! # Feature flags
//!
//! * `uuid` — convert to and from `uuid::Uuid`.
//! * `rust_decimal` — convert to and from `rust_decimal::Decimal`.
//! * `time` — convert `Datetime` to and from `time::OffsetDateTime`
//!   (requires Rust 1.88).
//! * `chrono` — convert `Datetime` to and from `chrono::DateTime`.
//! * `jiff` — convert `Datetime` to and from `jiff::Timestamp` and `Zoned`.
//!
//! # Compatibility
//!
//! Requires Tarantool 3.0 or later for space operations: the client addresses
//! spaces and indexes by name, which the protocol gained in 3.0. Exact
//! lookups also check primary key arity. Against 2.10–2.11, `call`,
//! `eval`, transactions and watchers still work; [`Client::server_info`]
//! reports what the handshake negotiated.

#![forbid(unsafe_code)]

mod auth;
mod client;
mod codec;
mod connection;
mod error;
mod iproto;
mod msgpack;
mod options;
pub mod sql;
#[cfg(feature = "tls")]
mod tls;
mod tuple;
pub mod types;
mod update;
mod watcher;

pub use client::{
    Client, Index, Page, Paged, PushCall, RawTuple, Select, ServerInfo, Space, Stream, StreamSpace,
    TxOptions,
};
pub use error::{Error, ErrorCode, Result, ServerError};
pub use iproto::{Feature, Isolation, Iter};
pub use options::{ConnectOptions, DEFAULT_PORT, Reconnect};
#[cfg(feature = "tls")]
pub use tls::TlsOptions;
pub use tuple::{Args, Key, NamedArg};
pub use types::{Datetime, Decimal, Interval, Uuid};
pub use update::{FieldRef, Update};
pub use watcher::Watcher;

/// A dynamically typed `MessagePack` value, re-exported from [`rmpv`].
///
/// Use it for dynamic data. Invalid UTF-8 strings can become binary values
/// through serde; use [`RawTuple`] for byte-preserving migrations.
pub use rmpv::Value;

/// Cache identity within one client. Invalidate when either field changes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct SchemaToken {
    /// Connection generation, incremented even when the schema version repeats.
    pub generation: u64,
    /// Highest observed schema version on this link, zero until observed.
    pub version: u64,
}

/// The examples in `README.md`, compiled and run as doctests so the front
/// page cannot drift from the API it advertises.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;
