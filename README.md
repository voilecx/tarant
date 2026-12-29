# tarant

An async Rust client for [Tarantool](https://www.tarantool.io), built on
[tokio](https://tokio.rs). It speaks the binary protocol natively, is typed
end to end, and stays out of your way.

[![crates.io](https://img.shields.io/crates/v/tarant?logo=rust&logoColor=white)](https://crates.io/crates/tarant)
[![docs.rs](https://img.shields.io/docsrs/tarant)](https://docs.rs/tarant)
[![CI](https://github.com/voilecx/tarant/actions/workflows/ci.yml/badge.svg)](https://github.com/voilecx/tarant/actions/workflows/ci.yml)
[![MSRV](https://img.shields.io/crates/msrv/tarant)](#compatibility)
[![license](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue)](#license)

```toml
[dependencies]
tarant = "0.6"
tokio = { version = "1", features = ["full"] }
serde = { version = "1", features = ["derive"] }
```

```rust
use serde::{Deserialize, Serialize};
use tarant::{Client, Iter, Update};

#[derive(Serialize, Deserialize)]
struct User {
    id: u64,
    name: String,
    age: u32,
}

async fn example() -> tarant::Result<()> {
    let client = Client::connect("tarantool://app:secret@127.0.0.1:3301").await?;
    let users = client.space::<User>("users");

    users.insert(&User { id: 1, name: "ann".into(), age: 30 }).await?;

    let ann: Option<User> = users.get(1).await?;
    let adults: Vec<User> = users.index("age").select(18).iterator(Iter::Ge).limit(100).await?;

    users.update(1, Update::new().add(3, 1)).await?;
    Ok(())
}
```

## Why another client

The existing Rust connectors either target the C API from inside a Tarantool
process, or stopped at Tarantool 2.10 and never picked up streams, watchers or
name-addressed spaces. `tarant` is written against the 3.x protocol and the
`tokio` ecosystem, with the API surface a service actually needs.

- **One connection, many requests.** A `Client` is a cheap handle onto a
  background task that owns the socket. Requests are pipelined and matched to
  replies by their `sync`. Clone the `Client` to share that connection;
  bounded queues apply backpressure rather than buffering unlimited work.
- **Types at the boundary.** A tuple is anything `serde` turns into a
  MessagePack array: a struct, a tuple, a `Vec`. Use `NamedArg(options)` to
  pass a struct as one named Lua table. `call` and `eval` decode the entire
  return list. Use `call_one::<T>` or `eval_one::<T>` when a function must
  return exactly one value, including an array or a nullable result.
- **Errors you can branch on.** A rejection arrives as `ServerError` carrying
  the numeric `ErrorCode` and the full error stack. Match on
  `ErrorCode::TUPLE_FOUND`, never on a message string.
- **Reconnects that keep their promises.** A dropped link is re-established
  with backoff and jitter, the handshake replayed and every watcher
  re-subscribed; a `box.shutdown` announcement drains in-flight requests and
  reconnects. A lost in-flight request is not replayed: the server may have
  executed it. A lost commit reply leaves the transaction outcome unknown.
- **Nothing unsafe, nothing hidden.** `#![forbid(unsafe_code)]`, every public
  item documented, clippy `pedantic` and `nursery` clean under the lint
  table in `Cargo.toml`.

## What it covers

| Area | Support |
|---|---|
| CRUD | `insert`, `replace`, `upsert`, `get`, `select`, `update`, `delete`, typed through `serde` |
| Indexes | primary and secondary by name, every iterator type |
| Pagination | cursor-based (`IPROTO_POSITION`), not a snapshot |
| Procedures | `call` and `eval` with typed arguments and returns |
| Transactions | streams, `begin`/`commit`/`rollback`, isolation levels, server-side timeout, rollback on drop |
| Watchers | `box.broadcast` subscriptions that survive reconnects, plus `watch_once` |
| SQL | `query`, `execute`, prepared statements, named parameters, on a client or in a transaction |
| Types | `decimal` (up to 76 digits on Tarantool 3.5+), `uuid`, `datetime`, `interval` |
| Session push | Legacy `box.session.push` chunks; prefer `box.broadcast` and watchers |
| Protocol | feature negotiation, `chap-sha1` auth, graceful-shutdown handling, `MP_ERROR` stacks |

To read the newest tuple under a composite key prefix, use
`events.select(player).iterator(Iter::Req).first().await?`. This requests at
most one row in reverse equality order, returning `Option<Event>` without a
result vector. `first()` also respects secondary indexes, offsets and cursors.
Use `first_raw()` for the same lookup when copying an encoded tuple, including
non-UTF-8 strings and extension fields, without deserializing it.

## Cursor pagination

Unlike an offset, a cursor resumes at a position in index order. Reuse it
with the same space, index, iterator and key. If another writer moves a row
across that position by changing its sort key, it can be skipped or repeated:

```rust
use serde::Deserialize;
use tarant::{Client, Iter};

#[derive(Deserialize)]
struct Event {
    id: u64,
    payload: String,
}

async fn drain(client: &Client) -> tarant::Result<()> {
    let events = client.space::<Event>("events");
    let mut cursor: Option<String> = None;
    loop {
        let mut select = events.select(()).iterator(Iter::All).limit(500);
        if let Some(position) = cursor {
            select = select.after(position);
        }
        let page = select.page().await?;
        if page.rows.is_empty() {
            break;
        }
        // ... process page.rows ...
        cursor = page.position;
        if cursor.is_none() {
            break;
        }
    }
    Ok(())
}
```

## Transactions

```rust
use std::time::Duration;
use tarant::{Client, Isolation, TxOptions};

async fn transfer(client: &Client) -> tarant::Result<()> {
    let mut tx = client.stream();
    tx.begin(TxOptions::new()
        .isolation(Isolation::ReadConfirmed)
        .timeout(Duration::from_secs(5)))
        .await?;

    let mut rows = tx.space::<(u64, String)>("users");
    rows.insert(&(1, "ann".into())).await?;

    tx.commit().await
}
```

Use `tx.space()`, not `client.space()`, for transactional DML. Stream
operations take `&mut self`; await them sequentially. Dropping a stream is a
best-effort rollback on its original connection, not a commit guarantee.
Do not mix raw transaction control in Lua or SQL with managed `begin`.
A raw stream stays pinned until rollback or drop.

After a failed or cancelled operation, roll back or discard the stream.
A lost link invalidates its transactions. If `commit()` is cancelled or
returns `Error::TransactionOutcomeUnknown`, reconcile the operation using
an application identifier. Neither a retry nor a subsequent rollback
establishes the outcome of an earlier commit.

Interactive transactions need the server's MVCC transaction manager
(`database.use_mvcc_engine: true`). Without it, any DML inside a transaction
aborts it with `TRANSACTION_YIELD`.

A transaction can also be **synchronous** with `TxOptions::new().synchronous()`
(advertised since Tarantool 3.2). The synchronous queue needs an owner,
including on a standalone node. A fully local write cannot be synchronous.

## SQL

SQL runs on the same spaces as everything else, so the two APIs mix freely.
Statements that return rows go through `query`, the rest through `execute`;
both decode through `serde` exactly like tuples.

```rust
use tarant::sql::Named;
use tarant::Client;

async fn report(client: &Client) -> tarant::Result<()> {
    let adults: Vec<(u64, String)> = client
        .query("SELECT id, name FROM users WHERE age >= :min", (Named("min", 18),))
        .await?
        .rows;

    let done = client.execute("DELETE FROM sessions WHERE expires < ?", 1_700_000_000u64).await?;
    println!("removed {} rows", done.row_count);

    // Parse once, run many times.
    let insert = client.prepare("INSERT INTO events (kind, payload) VALUES (?, ?)").await?;
    for kind in ["start", "stop"] {
        insert.execute((kind, "{}")).await?;
    }
    Ok(())
}
```

A plain value binds at its absolute one-based argument position. For
`SELECT ?, :x`, pass `(9, Named("x", 7))`, not the reverse. Named values
can trade places with other named values. Prepared statements reject slot
collisions. Identical preparations share one registration per client. Only
use a statement with its own client or clones. After reconnect the next use
re-prepares; a changed result or parameter description requires a new handle.

## Field types

Tarantool's `decimal`, `uuid`, `datetime` and `interval` are MessagePack
extensions, not strings or numbers, and a field of that type accepts nothing
else. Each has a value type that encodes itself correctly, so it drops into a
tuple `struct` with no attributes:

```rust
use serde::{Deserialize, Serialize};
use tarant::{Datetime, Decimal, Interval, Uuid};

#[derive(Serialize, Deserialize)]
struct Order {
    id: Uuid,
    total: Decimal,
    placed_at: Datetime,
    valid_for: Interval,
}
```

`Uuid` and `Decimal` parse from strings. For composite keys and tuple
fields, convert external UUIDs to `tarant::Uuid` or use the `uuid` feature's
`#[serde(with = "tarant::types::uuid_serde")]` field adapter. An external
`uuid::Uuid` is converted automatically only as a standalone scalar key or
argument; inside a tuple its ordinary serde encoding is binary.

For byte-preserving migrations, use `select(...).raw()`, `get_raw`,
`insert_raw` and `replace_raw` with `RawTuple`. Round-tripping invalid UTF-8
through `Value` can turn MessagePack strings into binary values.
`insert_arrow` requires an Arrow-enabled server and a compatible engine;
the protocol feature alone is not enough. Supply exactly one record batch.

## Watchers

A watcher holds the latest value broadcast for a key and wakes when it
changes. It survives reconnects to a compatible server. New subscribers
wait for the current generation's first event. `watch_once::<T>` returns
`Option<T>`: `None` means the key is missing.

```rust
use tarant::Client;

async fn follow_config(client: &Client) -> tarant::Result<()> {
    let mut config = client.watch("app.config").await?;
    loop {
        let value: serde_json::Value = config.get()?;
        // ... apply it ...
        config.changed().await?;
    }
}
```

## Works with `tarantool/queue`

Every [queue](https://github.com/tarantool/queue) operation is a stored
function whose name carries the tube — `queue.tube.jobs:take` — and
`call` sends that name verbatim, exactly as `net.box` does:

```rust
use tarant::{Client, Value};

type Task = (u64, String, String);

async fn work(client: &Client) -> tarant::Result<()> {
    client.call::<(Task,)>("queue.tube.jobs:put", ("hello", Value::Map(vec![]))).await?;
    let taken: Vec<Option<Task>> = client.call("queue.tube.jobs:take", 5.0f64).await?;
    if let Some(Some((id, _state, _data))) = taken.into_iter().next() {
        client.call::<(Task,)>("queue.tube.jobs:ack", id).await?;
    }
    Ok(())
}
```

`tests/queue.rs` runs the whole lifecycle — put, take, ack, release, bury,
kick, delete, statistics — against a live server with the module installed.

One caveat, and it is queue semantics rather than the client's: the queue
pins a taken task to the session that took it and releases it when that
session ends. A reconnect opens a new session, so tasks taken before a
dropped link go back to `ready`, and a later `ack` on them fails with
"Task was not taken". If acks must survive reconnects, use the queue's
shared-session protocol: `queue.cfg{ttr = N}`, keep the UUID from
`queue.identify()` and re-identify after each reconnect. The UUID is a
16-byte Lua string. On 3.x, expose it as `require('varbinary').new(id)`
for transport, and use a server wrapper calling `queue.identify(tostring(bin))`
when sending it back as `Value::Binary`. Direct binary arguments normally
arrive as `varbinary`, not the string required by `uuid.frombin`.

## TLS

Enable the `tls` Cargo feature and pass `TlsOptions` to `ConnectOptions::tls`.
Connections use plain TCP until you call this method. Once configured, every
connection, including a reconnect, must complete TLS before the Tarantool
greeting. A failed handshake never falls back to plain TCP.

Use the DNS name or IP address on the server certificate, without a port.
For example, you can connect to an IP address while verifying `db.internal`.
The client trusts only the CA certificates in the supplied PEM bundle.

```rust,no_run
# #[cfg(feature = "tls")]
# async fn example() -> Result<(), Box<dyn std::error::Error>> {
use tarant::{Client, ConnectOptions, TlsOptions};

let ca = std::fs::read("ca.pem")?;
let tls = TlsOptions::new("db.internal", &ca)?;
let options = ConnectOptions::new("192.0.2.10:3301").tls(tls);
let client = Client::with_options(options).await?;
client.ping().await?;
# Ok(())
# }
```

For mutual TLS, replace the `TlsOptions::new` line with the following.
Put the client certificate first in the PEM chain, followed by any
intermediates. The private key must be unencrypted PEM.

```rust,no_run
# #[cfg(feature = "tls")]
# fn example(ca: Vec<u8>) -> Result<(), Box<dyn std::error::Error>> {
# use tarant::TlsOptions;
let chain = std::fs::read("client-chain.pem")?;
let key = std::fs::read("client-key.pem")?;
let tls = TlsOptions::with_client_auth("db.internal", &ca, &chain, &key)?;
# Ok(())
# }
```

The connect timeout includes TLS negotiation. Tarantool user credentials
are configured separately with `ConnectOptions::user` and `password`.
TLS handshake rejections return `Error::Tls` rather than a transient socket
error. Inspect `std::error::Error::source` for the underlying cause.

## Timeouts and keepalive

`ConnectOptions::request_timeout` includes waiting for admission, the reply,
and push consumption. Expired requests still waiting for dispatch are skipped.
Once buffered for the socket, a write can execute even after a timeout.
Only retry idempotent operations. Configure `max_in_flight` (default 4096)
and `max_queued_bytes` (default 64 MiB, also the maximum individual encoded
request). These budgets exclude responses and callers waiting for admission.
`ConnectOptions::keepalive(interval)` sends `IPROTO_PING` when a link has
been silent for `interval`, and drops it as dead after a second silent
interval — useful behind load balancers, but a server whose TX thread is
blocked that long will look dead. `ConnectOptions::max_packet_size` caps the
largest response frame accepted (default: the protocol maximum, 2 GiB);
lower it when the server is not fully trusted.

## Compatibility

**Tarantool 3.0 and later.** The client addresses spaces and indexes by name,
which the protocol gained in 3.0. `get` requires a complete primary key;
the first lookup per schema reads `_vspace` and `_vindex` to distinguish
an exact key from a TREE prefix. Use `select` for prefixes. Compare
`Client::schema_token()` rather than a version alone across reconnects.
Against 2.10–2.11, `call`, `eval`, transactions and watchers still work;
`Client::server_info()` reports the initial handshake. CI runs the full
integration suite against 3.0 and 3.8.

`box.session.push()` is deprecated in Tarantool 3.0 and later. The push API
remains available for legacy stored procedures; new server code should use
`box.broadcast()` with [`Client::watch`].

**Rust 1.85 and later** (edition 2024), on tokio 1.x. The `time` feature is
the one exception: it needs Rust 1.88, which is what `time` 0.3.47 — the
release that fixed RUSTSEC-2026-0009 — requires.

## Feature flags

| Flag | Effect |
|---|---|
| `tls` | TLS 1.2 and 1.3 with optional client certificates via rustls and AWS-LC |
| `uuid` | convert to and from [`uuid::Uuid`] |
| `rust_decimal` | convert to and from [`rust_decimal::Decimal`] |
| `time` | convert `Datetime` to and from [`time::OffsetDateTime`] |
| `chrono` | convert `Datetime` to and from [`chrono::DateTime`] |
| `jiff` | convert `Datetime` to and from [`jiff::Timestamp`] and `Zoned` |

None are on by default; the crate's own value types need no dependency.

[`uuid::Uuid`]: https://docs.rs/uuid
[`rust_decimal::Decimal`]: https://docs.rs/rust_decimal
[`time::OffsetDateTime`]: https://docs.rs/time
[`chrono::DateTime`]: https://docs.rs/chrono
[`jiff::Timestamp`]: https://docs.rs/jiff

## Testing

Unit tests cover the wire format against the byte sequences in the Tarantool
manual and need no server. The integration suite runs against a real instance,
and `compose.yaml` brings one up:

```sh
docker compose up --wait
TARANT_TEST_ADDR=tarantool://tarant:tarant@127.0.0.1:3301 cargo test
```

Use a dedicated instance per run. `TARANT_TEST_DISPOSABLE=1` opts into the
standalone leadership test. `TARANT_TEST_QUEUE=1` requires the Lua queue
module instead of skipping it. Without `TARANT_TEST_ADDR` the live tests skip.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally
submitted for inclusion in this crate by you, as defined in the Apache-2.0
license, shall be dual licensed as above, without any additional terms or
conditions.
