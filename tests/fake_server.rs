//! Integration tests against a scripted in-process iproto server.
//!
//! A real Tarantool cannot be told to misbehave on cue — answer a request
//! with garbage UTF-8, announce a shutdown, stall a handshake — so these
//! tests speak the wire protocol themselves: a [`FakeServer`] accepts the
//! connection, writes the greeting, answers `IPROTO_ID` with a full feature
//! set, and then reads/writes frames exactly as the test scripts. Only the
//! public [`Client`] API is exercised; every test body is wrapped in a 10 s
//! timeout so a hung client becomes a failure, not a stall.

use std::io;
use std::time::Duration;

use rmpv::Value;
use tarant::{Client, ConnectOptions, Error, Isolation, Reconnect};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(10);

mod ty {
    pub const EVAL: u64 = 0x08;
    pub const PREPARE: u64 = 0x0d;
    pub const BEGIN: u64 = 0x0e;
    pub const COMMIT: u64 = 0x0f;
    pub const ROLLBACK: u64 = 0x10;
    pub const PING: u64 = 0x40;
    pub const ID: u64 = 0x49;
    pub const WATCH: u64 = 0x4a;
    pub const UNWATCH: u64 = 0x4b;
    pub const CHUNK: u64 = 0x80;
    pub const EVENT: u64 = 0x4c;
}

/// One request or reply, header keys already lifted out.
struct Frame {
    ty: u64,
    sync: u64,
    stream_id: u64,
    body: Value,
}

/// The server end of one accepted socket.
struct Conn<S = TcpStream> {
    stream: S,
    shutdown_announced: bool,
}

/// Serialise a frame: `0xce` + u32 length, then header map, then body bytes.
fn encode_frame(ty: u64, sync: u64, body: &[u8]) -> Vec<u8> {
    let mut header = Vec::new();
    rmpv::encode::write_value(
        &mut header,
        &Value::Map(vec![
            (Value::from(0x00u64), Value::from(ty)),
            (Value::from(0x01u64), Value::from(sync)),
        ]),
    )
    .expect("header encodes");
    let mut frame = Vec::with_capacity(5 + header.len() + body.len());
    frame.push(0xce);
    frame.extend_from_slice(&u32::try_from(header.len() + body.len()).unwrap().to_be_bytes());
    frame.extend_from_slice(&header);
    frame.extend_from_slice(body);
    frame
}

fn ok_body() -> Vec<u8> {
    let mut body = Vec::new();
    rmpv::encode::write_value(&mut body, &Value::Map(vec![])).expect("map encodes");
    body
}

fn event_body(key: &str, data: Value) -> Vec<u8> {
    let mut body = Vec::new();
    rmpv::encode::write_value(
        &mut body,
        &Value::Map(vec![(Value::from(0x57u64), Value::from(key)), (Value::from(0x58u64), data)]),
    )
    .expect("map encodes");
    body
}

fn is_shutdown_watch(frame: &Frame) -> bool {
    frame
        .body
        .as_map()
        .and_then(|map| map.iter().find(|(k, _)| k.as_u64() == Some(0x57)).map(|(_, v)| v.as_str()))
        == Some(Some("box.shutdown"))
}

impl<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin> Conn<S> {
    /// The 128-byte greeting: version line padded to 64, salt line to 64.
    async fn write_greeting(&mut self) {
        let mut greeting = Vec::with_capacity(128);
        greeting
            .extend_from_slice(b"Tarantool 3.0.0 (Binary) aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
        greeting.resize(63, b' ');
        greeting.push(b'\n');
        greeting.extend_from_slice(b"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=");
        greeting.resize(128, b' ');
        self.stream.write_all(&greeting).await.expect("greeting write");
        self.stream.flush().await.unwrap();
    }

    /// Read one raw frame; `None` on a clean EOF.
    async fn read_frame(&mut self) -> Option<Frame> {
        let mut prefix = [0u8; 5];
        match self.stream.read_exact(&mut prefix).await {
            Ok(_) => {}
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return None,
            Err(err) => panic!("read failed: {err}"),
        }
        assert_eq!(prefix[0], 0xce, "frame length must be a msgpack u32");
        let len = u32::from_be_bytes(prefix[1..5].try_into().unwrap()) as usize;
        let mut buf = vec![0u8; len];
        self.stream.read_exact(&mut buf).await.expect("frame body");
        let mut slice = buf.as_slice();
        let header = rmpv::decode::read_value(&mut slice).expect("header map");
        let body = rmpv::decode::read_value(&mut slice).expect("body map");
        let mut ty = None;
        let mut sync = 0;
        let mut stream_id = 0;
        for (k, v) in header.as_map().expect("header is a map") {
            match k.as_u64() {
                Some(0x00) => ty = v.as_u64(),
                Some(0x01) => sync = v.as_u64().unwrap_or(0),
                Some(0x0a) => stream_id = v.as_u64().expect("stream id"),
                _ => {}
            }
        }
        Some(Frame { ty: ty.expect("request type"), sync, stream_id, body })
    }

    /// Read the next frame a test cares about. The client's housekeeping
    /// `box.shutdown` subscription — a WATCH at connect, an ack-WATCH per
    /// event — is answered/acknowledged here and never surfaces.
    async fn next(&mut self) -> Option<Frame> {
        loop {
            let frame = self.read_frame().await?;
            if frame.ty == ty::WATCH && is_shutdown_watch(&frame) {
                if !self.shutdown_announced {
                    self.shutdown_announced = true;
                    self.event("box.shutdown", Value::from(false)).await;
                }
                continue;
            }
            return Some(frame);
        }
    }

    /// Collect business frames until the socket goes quiet for `within`.
    async fn drain(&mut self, within: Duration) -> Vec<Frame> {
        let mut seen = Vec::new();
        let deadline = tokio::time::Instant::now() + within;
        while let Ok(frame) = timeout(deadline - tokio::time::Instant::now(), self.next()).await {
            match frame {
                Some(frame) => seen.push(frame),
                None => break,
            }
        }
        seen
    }

    async fn write_frame(&mut self, ty: u64, sync: u64, body: &[u8]) {
        self.stream.write_all(&encode_frame(ty, sync, body)).await.expect("frame write");
        self.stream.flush().await.unwrap();
    }

    async fn ok(&mut self, sync: u64) {
        self.write_frame(0x00, sync, &ok_body()).await;
    }

    async fn event(&mut self, key: &str, data: Value) {
        self.write_frame(ty::EVENT, 0, &event_body(key, data)).await;
    }

    /// Answer the `IPROTO_ID` feature exchange as a 3.x server would.
    async fn handshake(&mut self) {
        let frame = self.read_frame().await.expect("IPROTO_ID");
        assert_eq!(frame.ty, ty::ID, "first request must be IPROTO_ID");
        let fields = frame.body.as_map().unwrap();
        assert_eq!(fields.len(), 2);
        assert!(fields.iter().any(|(k, v)| k.as_u64() == Some(0x54) && v.as_u64().is_some()));
        assert!(fields.iter().any(|(k, v)| k.as_u64() == Some(0x55) && v.as_array().is_some()));
        let mut body = Vec::new();
        rmpv::encode::write_value(
            &mut body,
            &Value::Map(vec![
                (Value::from(0x54u64), Value::from(10u64)),
                (
                    Value::from(0x55u64),
                    Value::from(
                        [0u64, 1, 2, 3, 4, 5, 6, 11, 12]
                            .iter()
                            .map(|c| Value::from(*c))
                            .collect::<Vec<_>>(),
                    ),
                ),
            ]),
        )
        .expect("id body encodes");
        self.write_frame(0x00, frame.sync, &body).await;
    }

    /// `true` once the peer closes the socket (read hits EOF).
    async fn closed(&mut self, within: Duration) -> bool {
        timeout(within, async {
            let mut byte = [0u8; 1];
            loop {
                match self.stream.read(&mut byte).await {
                    Ok(0) => return true,
                    Ok(_) => {} // late bytes; keep waiting for EOF
                    Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return true,
                    Err(err) => panic!("read failed: {err}"),
                }
            }
        })
        .await
        .unwrap_or(false)
    }
}

/// Bind a listener; `accept*` yields a [`Conn`].
struct FakeServer {
    listener: TcpListener,
    addr: String,
}

impl FakeServer {
    async fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
        Self { listener, addr }
    }

    /// Accept a socket without any greeting — the test drives the schedule.
    async fn accept_raw(&self) -> Conn {
        let (stream, _) = self.listener.accept().await.expect("accept");
        Conn { stream, shutdown_announced: false }
    }

    fn options(&self) -> ConnectOptions {
        ConnectOptions::new(self.addr.clone())
            .connect_timeout(Duration::from_secs(2))
            .request_timeout(Duration::from_secs(3))
    }
}

fn reconnecting(server: &FakeServer) -> ConnectOptions {
    server.options().reconnect(Reconnect::Backoff {
        min: Duration::from_millis(20),
        max: Duration::from_millis(200),
    })
}

async fn answer_begin(conn: &mut Conn) -> u64 {
    let frame = conn.next().await.unwrap();
    assert_eq!(frame.ty, ty::BEGIN);
    assert_ne!(frame.stream_id, 0);
    conn.ok(frame.sync).await;
    frame.stream_id
}

#[tokio::test]
async fn dropping_transaction_rolls_back_its_stream() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let (client, mut conn) = connect(&server, server.options()).await;
        let mut stream = client.stream();
        let (result, id) = tokio::join!(stream.begin(Isolation::Default), answer_begin(&mut conn));
        result.unwrap();
        drop(stream);
        let rollback = conn.next().await.unwrap();
        assert_eq!((rollback.ty, rollback.stream_id), (ty::ROLLBACK, id));
        conn.ok(rollback.sync).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelled_rollback_cannot_escape_into_autocommit() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let (client, mut conn) = connect(&server, server.options()).await;
        let mut stream = client.stream();
        let (result, id) = tokio::join!(stream.begin(Isolation::Default), answer_begin(&mut conn));
        result.unwrap();
        let rollback = tokio::select! {
            result = stream.rollback() => panic!("premature rollback: {result:?}"),
            frame = conn.next() => frame.unwrap(),
        };
        assert_eq!((rollback.ty, rollback.stream_id), (ty::ROLLBACK, id));
        conn.ok(rollback.sync).await;
        let result = stream.eval::<()>("box.space.t:insert{1}", ()).await;
        assert!(matches!(
            result,
            Err(Error::TransactionOutcomeUnknown | Error::TransactionAborted)
        ));
        let (ping, ()) = tokio::join!(client.ping(), async {
            let frame = conn.next().await.unwrap();
            assert_eq!(frame.ty, ty::PING);
            conn.ok(frame.sync).await;
        });
        ping.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn begin_during_reconnect_never_reaches_replacement() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let (client, conn) = connect(&server, reconnecting(&server)).await;
        drop(conn);
        let mut replacement = server.accept_raw().await;
        let mut stream = client.stream();
        let (begin, ()) =
            tokio::join!(biased; stream.begin(Isolation::Default), serve(&mut replacement));
        assert!(matches!(begin, Err(Error::Closed | Error::TransactionAborted)));
        drop(stream);
        let (ping, ()) = tokio::join!(client.ping(), async {
            let frame = replacement.next().await.unwrap();
            assert_eq!(frame.ty, ty::PING);
            replacement.ok(frame.sync).await;
        });
        ping.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelled_subscription_unwatches_without_first_event() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let (client, mut conn) = connect(&server, server.options()).await;
        let watch = tokio::select! {
            _ = client.watch("pending") => panic!("watch resolved before first event"),
            frame = conn.next() => frame.unwrap(),
        };
        assert_eq!(watch.ty, ty::WATCH);
        let unwatch = conn.next().await.unwrap();
        assert_eq!(unwatch.ty, ty::UNWATCH);
        assert_eq!(unwatch.body, watch.body);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn new_watcher_waits_for_replacement_value() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let (client, mut conn) = connect(&server, reconnecting(&server)).await;
        let (first, ()) = tokio::join!(client.watch("k"), async {
            assert_eq!(conn.next().await.unwrap().ty, ty::WATCH);
            conn.event("k", Value::from(1)).await;
            assert_eq!(conn.next().await.unwrap().ty, ty::WATCH);
        });
        let first = first.unwrap();
        assert_eq!(first.get::<u8>().unwrap(), 1);
        drop(conn);
        let mut conn = accept_ready(&server).await;
        assert_eq!(conn.next().await.unwrap().ty, ty::WATCH);
        let mut second = std::pin::pin!(client.watch("k"));
        tokio::select! {
            biased;
            _ = &mut second => panic!("stale watch resolved before replacement event"),
            () = tokio::task::yield_now() => {}
        }
        conn.event("k", Value::from(2)).await;
        assert_eq!(second.await.unwrap().get::<u8>().unwrap(), 2);
        assert_eq!(first.get::<u8>().unwrap(), 2);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn push_call_keeps_connection_alive_without_client() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let (client, mut conn) = connect(&server, server.options()).await;
        let mut call = client.eval_with_pushes::<(u8,)>("return 2", ()).await.unwrap();
        let frame = conn.next().await.unwrap();
        drop(client);
        conn.write_frame(ty::CHUNK, frame.sync, &[0x81, 0x30, 0x91, 1]).await;
        assert_eq!(call.next_push::<u8>().await.unwrap(), Some(1));
        conn.write_frame(0, frame.sync, &[0x81, 0x30, 0x91, 2]).await;
        assert_eq!(call.finish().await.unwrap(), (2,));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn silent_push_call_times_out_while_reading() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let options = server.options().request_timeout(Duration::from_millis(200));
        let (client, mut conn) = connect(&server, options).await;
        let mut call = client.eval_with_pushes::<()>("return", ()).await.unwrap();
        assert_eq!(conn.next().await.unwrap().ty, ty::EVAL);
        assert!(matches!(call.next_push::<u8>().await, Err(Error::Timeout(_))));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn silent_replacement_gets_its_own_keepalive_probe() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let options = reconnecting(&server).keepalive(Duration::from_millis(100));
        let (_client, mut conn) = connect(&server, options).await;
        assert_eq!(conn.next().await.unwrap().ty, ty::PING);
        drop(conn);
        let mut conn = accept_ready(&server).await;
        // Do not send even the initial shutdown event: any incoming packet
        // could mask a stale outstanding keepalive from the original link.
        loop {
            let frame = conn.read_frame().await.expect("closed before probing replacement");
            if frame.ty == ty::PING {
                conn.ok(frame.sync).await;
                break;
            }
            assert!(is_shutdown_watch(&frame));
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn admission_under_backpressure_obeys_request_deadline() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let options = reconnecting(&server).request_timeout(Duration::from_millis(200));
        let (client, conn) = connect(&server, options).await;
        drop(conn);
        let _stalled = server.accept_raw().await;
        // Exceed both the deferred queue and command channel while the
        // greeting is withheld. No waiter should need a successful redial.
        let mut requests = tokio::task::JoinSet::new();
        for _ in 0..10_000 {
            let client = client.clone();
            requests.spawn(async move { client.ping().await });
        }
        timeout(Duration::from_secs(1), async {
            while let Some(result) = requests.join_next().await {
                assert!(matches!(result.unwrap(), Err(Error::Timeout(_))));
            }
        })
        .await
        .expect("admission waited for the two-second handshake timeout");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn unknown_id_falls_back_without_advertising_transactions() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let (client, mut conn) = tokio::join!(Client::with_options(server.options()), async {
            let mut conn = server.accept_raw().await;
            conn.write_greeting().await;
            let id = conn.read_frame().await.unwrap();
            assert_eq!(id.ty, ty::ID);
            // ER_UNKNOWN_REQUEST_TYPE (48), as on a pre-ID server.
            conn.write_frame(0x8030, id.sync, &[0x81, 0x31, 0xa2, b'I', b'D']).await;
            conn
        });
        let client = client.unwrap();
        assert!(matches!(
            client.stream().begin(Isolation::Default).await,
            Err(Error::Unsupported(_))
        ));
        let (ping, ()) = tokio::join!(client.ping(), async {
            let frame = conn.read_frame().await.unwrap();
            assert_eq!(frame.ty, ty::PING);
            conn.ok(frame.sync).await;
        });
        ping.unwrap();
    })
    .await
    .unwrap();
}

/// Greet then handshake, in the order `connect` expects.
async fn serve(conn: &mut Conn) {
    conn.write_greeting().await;
    conn.handshake().await;
}

/// Connect a client while accepting its socket: `Client::connect` waits on
/// the greeting, so the two must be driven concurrently.
async fn connect(server: &FakeServer, options: ConnectOptions) -> (Client, Conn) {
    let server = async {
        let mut conn = server.accept_raw().await;
        serve(&mut conn).await;
        conn
    };
    let (client, conn) = tokio::join!(Client::with_options(options), server);
    (client.expect("connect"), conn)
}

/// Accept a reconnection: greeting + handshake, already negotiated.
async fn accept_ready(server: &FakeServer) -> Conn {
    let mut conn = server.accept_raw().await;
    serve(&mut conn).await;
    conn
}

#[tokio::test]
async fn non_utf8_error_fails_only_its_request() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let options = server.options();
        let (client, mut conn) = connect(&server, options).await;

        // Two concurrent pings; error out the first reply, answer the second.
        let (p1, p2) = {
            let (a, b) = (client.clone(), client.clone());
            (
                tokio::spawn(async move { a.ping().await }),
                tokio::spawn(async move { b.ping().await }),
            )
        };
        let f1 = conn.next().await.unwrap();
        let f2 = conn.next().await.unwrap();
        assert_eq!(f1.ty, ty::PING);
        assert_eq!(f2.ty, ty::PING);
        // {0x31: str "\xff\xfe"} — invalid UTF-8 on the wire, hand-built.
        conn.write_frame(0x8020, f1.sync, &[0x81, 0x31, 0xa2, 0xff, 0xfe]).await;
        conn.ok(f2.sync).await;

        let (r1, r2) = (p1.await.unwrap(), p2.await.unwrap());
        // Whichever request arrived first got the error reply.
        let (err, ok) = if matches!(r1, Err(Error::Server(_))) { (r1, r2) } else { (r2, r1) };
        match err {
            Err(Error::Server(err)) => {
                assert!(err.to_string().contains('\u{FFFD}'), "lossy decode: {err}");
            }
            other => panic!("expected Error::Server, got {other:?}"),
        }
        ok.expect("second ping ok");

        // The link survived: one more ping on the same connection.
        let p3 = tokio::spawn({
            let client = client.clone();
            async move { client.ping().await }
        });
        let f3 = conn.next().await.unwrap();
        assert_eq!(f3.ty, ty::PING);
        conn.ok(f3.sync).await;
        p3.await.unwrap().unwrap();
        assert!(conn.drain(Duration::from_millis(100)).await.is_empty());
    })
    .await
    .expect("test timed out");
}

#[tokio::test]
async fn second_watcher_gets_the_current_value() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let options = server.options();
        let (client, mut conn) = connect(&server, options).await;

        let w1 = tokio::spawn({
            let client = client.clone();
            async move { client.watch("k").await }
        });
        let frame = conn.next().await.unwrap();
        assert_eq!(frame.ty, ty::WATCH);
        assert_eq!(frame.body.as_map().unwrap()[0].1.as_str(), Some("k"));
        conn.event("k", Value::from("v1")).await;
        let w1 = w1.await.unwrap().unwrap();
        assert_eq!(w1.get::<String>().unwrap(), "v1");

        // The event is acked with another WATCH for the key.
        let ack = conn.next().await.unwrap();
        assert_eq!(ack.ty, ty::WATCH);

        // A second subscribe resolves from the cached value — within a
        // second, and without a new subscription WATCH on the wire.
        let w2 = timeout(Duration::from_secs(1), client.watch("k"))
            .await
            .expect("cached watch must resolve")
            .unwrap();
        assert_eq!(w2.get::<String>().unwrap(), "v1");
        let rest = conn.drain(Duration::from_millis(200)).await;
        assert!(
            rest.iter().all(|f| f.ty != ty::WATCH),
            "no extra subscription expected: {:?}",
            rest.iter().map(|f| f.ty).collect::<Vec<_>>()
        );
    })
    .await
    .expect("test timed out");
}

#[tokio::test]
async fn transaction_does_not_survive_reconnect() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let options = server.options().reconnect(Reconnect::Backoff {
            min: Duration::from_millis(20),
            max: Duration::from_millis(200),
        });
        let (client, conn) = connect(&server, options).await;

        // Answer the BEGIN, then kill the link once it has landed.
        let conn = tokio::spawn(async move {
            let mut conn = conn;
            let frame = conn.next().await.unwrap();
            assert_eq!(frame.ty, ty::BEGIN);
            conn.ok(frame.sync).await;
            conn
        });
        let mut stream = client.stream();
        stream.begin(Isolation::Default).await.expect("begin");
        drop(conn.await.unwrap());

        // The client reconnects and re-handshakes.
        let mut conn = accept_ready(&server).await;

        let err = stream.eval::<u64>("return 1", ()).await.unwrap_err();
        assert!(matches!(err, Error::Closed), "eval after reconnect: {err:?}");
        let err = stream.commit().await.unwrap_err();
        assert!(matches!(err, Error::Closed), "commit after reconnect: {err:?}");
        drop(stream); // its Drop rollback must also stay pinned to generation 0

        // Nothing transaction-shaped may have reached the new link.
        let seen = conn.drain(Duration::from_millis(300)).await;
        for frame in &seen {
            assert!(
                !matches!(frame.ty, ty::EVAL | ty::COMMIT | ty::ROLLBACK),
                "frame {:#x} leaked onto the new connection",
                frame.ty
            );
        }

        // …but the connection itself is healthy.
        let ping = tokio::spawn({
            let client = client.clone();
            async move { client.ping().await }
        });
        let frame = conn.next().await.unwrap();
        assert_eq!(frame.ty, ty::PING);
        conn.ok(frame.sync).await;
        ping.await.unwrap().unwrap();
    })
    .await
    .expect("test timed out");
}

#[tokio::test]
async fn timed_out_deferred_request_is_not_sent() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let options = server.options().request_timeout(Duration::from_millis(100)).reconnect(
            Reconnect::Backoff { min: Duration::from_millis(50), max: Duration::from_millis(500) },
        );
        let (client, conn) = connect(&server, options).await;
        drop(conn);

        // Withhold the greeting until the deferred request expires.
        let mut conn = server.accept_raw().await;
        let err = client.ping().await.unwrap_err();
        assert!(matches!(err, Error::Timeout(_)), "expected Timeout, got {err:?}");
        conn.write_greeting().await;
        conn.handshake().await;

        let seen = conn.drain(Duration::from_millis(300)).await;
        assert!(!seen.iter().any(|f| f.ty == ty::PING), "timed-out ping must not reach the server");
    })
    .await
    .expect("test timed out");
}

#[tokio::test]
async fn close_lets_in_flight_requests_finish() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let options = server.options();
        let (client, mut conn) = connect(&server, options).await;

        let ping = tokio::spawn({
            let client = client.clone();
            async move { client.ping().await }
        });
        let frame = conn.next().await.unwrap();
        assert_eq!(frame.ty, ty::PING);

        let mut first = std::pin::pin!(client.close());
        let mut second = std::pin::pin!(client.close());
        tokio::select! {
            biased;
            () = &mut first => panic!("close returned with an outstanding ping"),
            () = &mut second => panic!("concurrent close skipped draining"),
            () = tokio::task::yield_now() => {}
        }
        conn.ok(frame.sync).await;
        tokio::join!(first, second);
        ping.await.unwrap().expect("in-flight ping finishes");
        assert!(conn.closed(Duration::from_secs(1)).await);
        assert!(matches!(client.ping().await, Err(Error::Closed)));
    })
    .await
    .expect("test timed out");
}

#[tokio::test]
async fn graceful_shutdown_reconnects() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let options = server.options().reconnect(Reconnect::Backoff {
            min: Duration::from_millis(20),
            max: Duration::from_millis(200),
        });
        let (client, mut conn) = connect(&server, options).await;

        let subscription = conn.read_frame().await.unwrap();
        assert_eq!(subscription.ty, ty::WATCH);
        assert!(is_shutdown_watch(&subscription));
        conn.event("box.shutdown", Value::from(false)).await;
        let ack = conn.read_frame().await.unwrap();
        assert_eq!(ack.ty, ty::WATCH);
        assert!(is_shutdown_watch(&ack));
        conn.event("box.shutdown", Value::from(true)).await;
        assert!(conn.closed(Duration::from_secs(2)).await, "client must close the socket");

        let mut conn = accept_ready(&server).await;
        let ping = tokio::spawn({
            let client = client.clone();
            async move { client.ping().await }
        });
        let frame = conn.next().await.unwrap();
        assert_eq!(frame.ty, ty::PING);
        conn.ok(frame.sync).await;
        ping.await.unwrap().unwrap();
    })
    .await
    .expect("test timed out");
}

#[tokio::test]
async fn commit_cancelled_after_dispatch_cannot_be_retried() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let (client, mut conn) = connect(&server, server.options()).await;
        let mut tx = client.stream();
        let (result, id) = tokio::join!(tx.begin(Isolation::Default), answer_begin(&mut conn));
        result.unwrap();
        let commit = tokio::select! {
            reply = tx.commit() => panic!("commit finished before response: {reply:?}"),
            frame = conn.next() => frame.unwrap(),
        };
        assert_eq!((commit.ty, commit.stream_id), (ty::COMMIT, id));
        conn.write_frame(0x80e7, commit.sync, &ok_body()).await;
        assert!(matches!(tx.commit().await, Err(Error::TransactionOutcomeUnknown)));
        assert!(matches!(tx.eval::<()>("return", ()).await, Err(Error::TransactionOutcomeUnknown)));
        let (cleanup, ()) = tokio::join!(tx.rollback(), async {
            let frame = conn.next().await.unwrap();
            assert_eq!((frame.ty, frame.stream_id), (ty::ROLLBACK, id));
            conn.ok(frame.sync).await;
        });
        assert!(matches!(cleanup, Err(Error::TransactionOutcomeUnknown)));
    })
    .await
    .unwrap();
}

async fn prepared(conn: &mut Conn, sync: u64, id: u8) {
    conn.write_frame(0, sync, &[0x82, 0x43, id, 0x34, 0]).await;
}

async fn released(conn: &mut Conn, id: u8) {
    let frame = conn.next().await.unwrap();
    assert_eq!(frame.ty, ty::PREPARE);
    assert_eq!(frame.body, Value::Map(vec![(Value::from(0x43), Value::from(id))]));
    conn.ok(frame.sync).await;
}

#[tokio::test]
async fn shared_and_abandoned_prepares_release_exactly_once() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let (client, mut conn) = connect(&server, server.options()).await;
        let (one, two, ()) =
            tokio::join!(client.prepare("SELECT 1"), client.prepare("SELECT 1"), async {
                let frame = conn.next().await.unwrap();
                assert_eq!(frame.ty, ty::PREPARE);
                prepared(&mut conn, frame.sync, 42).await;
            });
        one.unwrap().unprepare().await.unwrap();
        let (result, ()) = tokio::join!(two.unwrap().unprepare(), released(&mut conn, 42));
        result.unwrap();
        let frame = tokio::select! {
            reply = client.prepare("SELECT 2") => panic!("premature PREPARE: {reply:?}"),
            frame = conn.next() => frame.unwrap(),
        };
        assert_eq!(frame.ty, ty::PREPARE);
        prepared(&mut conn, frame.sync, 43).await;
        released(&mut conn, 43).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancellation_releases_capacity_without_a_reply() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let (client, mut conn) =
            connect(&server, server.options().max_in_flight(1).max_queued_bytes(128)).await;
        assert!(matches!(
            client.eval::<()>("return ...", "x".repeat(256)).await,
            Err(Error::InvalidInput(_))
        ));
        let lost = tokio::select! {
            reply = client.ping() => panic!("premature reply: {reply:?}"),
            frame = conn.next() => frame.unwrap(),
        };
        let (result, ()) = tokio::join!(client.ping(), async {
            let frame = conn.next().await.unwrap();
            assert_ne!(lost.sync, frame.sync);
            conn.ok(lost.sync).await;
            conn.ok(frame.sync).await;
        });
        result.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn version_can_decrease_on_another_session() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let (client, mut conn) = connect(&server, reconnecting(&server)).await;
        let old = client.schema_token();
        let (ping, ()) = tokio::join!(client.ping(), async {
            let frame = conn.next().await.unwrap();
            let sync = u8::try_from(frame.sync).unwrap();
            conn.stream
                .write_all(&[0xce, 0, 0, 0, 8, 0x83, 0, 0, 1, sync, 5, 99, 0x80])
                .await
                .unwrap();
        });
        ping.unwrap();
        assert_eq!(client.schema_token().version, 99);
        drop(conn);
        let mut conn = accept_ready(&server).await;
        let (ping, ()) = tokio::join!(client.ping(), async {
            let frame = conn.next().await.unwrap();
            let sync = u8::try_from(frame.sync).unwrap();
            conn.stream
                .write_all(&[0xce, 0, 0, 0, 8, 0x83, 0, 0, 1, sync, 5, 3, 0x80])
                .await
                .unwrap();
        });
        ping.unwrap();
        assert_ne!(client.schema_token().generation, old.generation);
        assert_eq!(client.schema_version(), 3);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn close_interrupts_a_stalled_writer_and_redial() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let options = reconnecting(&server).request_timeout(Duration::from_millis(300));
        let (client, mut conn) = connect(&server, options.clone()).await;
        let operation = tokio::spawn({
            let client = client.clone();
            async move { client.eval::<()>("return ...", "x".repeat(12 * 1024 * 1024)).await }
        });
        let watch = conn.read_frame().await.unwrap();
        assert!(is_shutdown_watch(&watch));
        let mut prefix = [0; 5];
        conn.stream.read_exact(&mut prefix).await.unwrap();
        assert!(u32::from_be_bytes(prefix[1..].try_into().unwrap()) > 1024 * 1024);
        timeout(Duration::from_secs(2), client.close()).await.expect("close blocked by flush");
        assert!(matches!(operation.await.unwrap(), Err(Error::Closed | Error::Timeout(_))));
        let (client, original) = connect(&server, options).await;
        drop(original);
        let mut reconnect = server.accept_raw().await;
        timeout(Duration::from_secs(1), client.close()).await.expect("close blocked by handshake");
        assert!(reconnect.closed(Duration::from_secs(1)).await);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stale_statement_is_prepared_before_execution_on_replacement() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let (client, mut conn) = connect(&server, reconnecting(&server)).await;
        let (statement, ()) = tokio::join!(client.prepare("SELECT 1"), async {
            let frame = conn.next().await.unwrap();
            prepared(&mut conn, frame.sync, 40).await;
        });
        let statement = statement.unwrap();
        drop(conn);
        let mut conn = accept_ready(&server).await;
        let watch = conn.read_frame().await.unwrap();
        assert!(is_shutdown_watch(&watch));
        let (rows, ()) = tokio::join!(statement.query::<(u8,)>(()), async {
            let prepare = conn.next().await.unwrap();
            assert_eq!(prepare.ty, ty::PREPARE);
            prepared(&mut conn, prepare.sync, 41).await;
            let exec = conn.next().await.unwrap();
            assert_eq!(exec.ty, 0x0b);
            assert!(exec.body.as_map().unwrap().contains(&(Value::from(0x43), Value::from(41))));
            conn.write_frame(0, exec.sync, &[0x81, 0x30, 0x91, 0x91, 1]).await;
        });
        assert_eq!(rows.unwrap().rows, [(1,)]);
        let (cleanup, ()) = tokio::join!(statement.unprepare(), released(&mut conn, 41));
        cleanup.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn pipelined_requests_route_reversed_replies_by_sync() {
    timeout(LIMIT, async {
        let server = FakeServer::new().await;
        let (client, mut conn) = connect(&server, server.options()).await;
        let mut set = tokio::task::JoinSet::new();
        for n in 0..200u8 {
            let client = client.clone();
            set.spawn(async move {
                let (actual,) = client.eval::<(u8,)>("return ...", (n,)).await.unwrap();
                assert_eq!(actual, n);
            });
        }
        let mut replies = Vec::new();
        for _ in 0..200 {
            let frame = conn.next().await.unwrap();
            assert_eq!(frame.ty, ty::EVAL);
            let (_, args) = frame
                .body
                .as_map()
                .unwrap()
                .iter()
                .find(|(k, _)| k.as_u64() == Some(0x21))
                .unwrap();
            replies.push((frame.sync, u8::try_from(args[0].as_u64().unwrap()).unwrap()));
        }
        for (sync, n) in replies.into_iter().rev() {
            conn.write_frame(0, sync, &[0x81, 0x30, 0x91, 0xcc, n]).await;
        }
        while let Some(result) = set.join_next().await {
            result.unwrap();
        }
    })
    .await
    .expect("test timed out");
}

#[cfg(feature = "tls")]
mod tls {
    use std::sync::Arc;

    use tarant::TlsOptions;
    use tokio_rustls::TlsAcceptor;
    use tokio_rustls::rustls::crypto::aws_lc_rs::default_provider;
    use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
    use tokio_rustls::rustls::version::{TLS12, TLS13};
    use tokio_rustls::rustls::{
        RootCertStore, ServerConfig, SupportedProtocolVersion, server::WebPkiClientVerifier,
    };
    use tokio_rustls::server::TlsStream;

    use super::{
        Client, Conn, Duration, Error, FakeServer, LIMIT, TcpStream, reconnecting, timeout, ty,
    };

    fn acceptor(require_client: bool) -> TlsAcceptor {
        acceptor_with_versions(require_client, &[&TLS13, &TLS12])
    }

    fn acceptor_with_versions(
        require_client: bool,
        versions: &[&'static SupportedProtocolVersion],
    ) -> TlsAcceptor {
        let cert = CertificateDer::from_pem_slice(SERVER_CERT).unwrap();
        let key = PrivateKeyDer::from_pem_slice(SERVER_KEY).unwrap();
        let config = ServerConfig::builder_with_provider(default_provider().into())
            .with_protocol_versions(versions)
            .unwrap();
        let builder = if require_client {
            let mut roots = RootCertStore::empty();
            roots.add(CertificateDer::from_pem_slice(CLIENT_CA).unwrap()).unwrap();
            let verifier = WebPkiClientVerifier::builder_with_provider(
                roots.into(),
                default_provider().into(),
            )
            .build()
            .unwrap();
            config.with_client_cert_verifier(verifier)
        } else {
            config.with_no_client_auth()
        };
        let config = builder.with_single_cert(vec![cert], key).unwrap();
        TlsAcceptor::from(Arc::new(config))
    }

    async fn accept(server: &FakeServer, tls: &TlsAcceptor) -> Conn<TlsStream<TcpStream>> {
        let stream = tls.accept(server.accept_raw().await.stream).await.unwrap();
        let mut conn = Conn { stream, shutdown_announced: false };
        conn.write_greeting().await;
        conn.handshake().await;
        conn
    }

    #[test]
    fn rejects_invalid_tls_inputs() {
        assert!(TlsOptions::new("bad name", CA_CERT).is_err());
        assert!(TlsOptions::new("localhost", b"").is_err());
        assert!(TlsOptions::new("localhost", b"invalid").is_err());
        for (chain, key) in
            [(CLIENT_CERT, SERVER_KEY), (CLIENT_CERT, &b""[..]), (&b""[..], CLIENT_KEY)]
        {
            assert!(TlsOptions::with_client_auth("localhost", CA_CERT, chain, key).is_err());
        }
    }

    #[test]
    fn tls_diagnostics_preserve_causes_without_printing_credentials() {
        use std::error::Error as _;

        let options =
            TlsOptions::with_client_auth("localhost", CA_CERT, CLIENT_CERT, CLIENT_KEY).unwrap();
        let debug = format!("{options:?}");
        assert!(debug.contains("localhost"));
        assert!(!debug.contains("connector"));
        assert!(!debug.contains("PRIVATE KEY"));

        let mismatch = TlsOptions::with_client_auth("localhost", CA_CERT, CLIENT_CERT, SERVER_KEY)
            .unwrap_err();
        assert!(!mismatch.is_transient());
        assert!(matches!(
            mismatch.source().unwrap().downcast_ref::<tokio_rustls::rustls::Error>(),
            Some(tokio_rustls::rustls::Error::InconsistentKeys(_))
        ));

        let malformed = b"-----BEGIN PRIVATE KEY-----secret";
        let error =
            TlsOptions::with_client_auth("localhost", CA_CERT, CLIENT_CERT, malformed).unwrap_err();
        let cause = error.source().unwrap();
        let diagnostic = format!("{error:?} {error} {cause:?} {cause}");
        assert!(diagnostic.contains("client key PEM"));
        assert!(!diagnostic.contains("secret"));
        assert!(!diagnostic.contains("115, 101, 99, 114, 101, 116"));
    }

    #[tokio::test]
    async fn mutual_tls_requires_a_client_certificate() {
        timeout(LIMIT, async {
            let server = FakeServer::new().await;
            let tls = acceptor_with_versions(true, &[&TLS13]);
            let options = server.options().tls(TlsOptions::new("localhost", CA_CERT).unwrap());
            let (client, handshake) = tokio::join!(Client::with_options(options), async {
                tls.accept(server.accept_raw().await.stream).await
            });
            assert!(handshake.is_err());
            let Err(error) = client else { panic!("missing client certificate accepted") };
            assert!(matches!(error, Error::Tls { .. }), "{error:?}");
            assert!(!error.is_transient());

            let identity =
                TlsOptions::with_client_auth("localhost", CA_CERT, CLIENT_CERT, CLIENT_KEY)
                    .unwrap();
            let options = server.options().tls(identity);
            let (client, conn) = tokio::join!(Client::with_options(options), accept(&server, &tls));
            let _client = client.unwrap();
            let peer = conn.stream.get_ref().1.peer_certificates().unwrap();
            assert_eq!(peer[0], CertificateDer::from_pem_slice(CLIENT_CERT).unwrap());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn ping_before_and_after_tls_reconnect() {
        timeout(LIMIT, async {
            let server = FakeServer::new().await;
            let tls = acceptor(false);
            let options = reconnecting(&server).tls(TlsOptions::new("localhost", CA_CERT).unwrap());
            let (client, mut conn) =
                tokio::join!(Client::with_options(options), accept(&server, &tls));
            let client = client.unwrap();
            for attempt in 0..2 {
                if attempt == 1 {
                    drop(conn);
                    conn = accept(&server, &tls).await;
                }
                let (ping, ()) = tokio::join!(client.ping(), async {
                    let frame = conn.next().await.unwrap();
                    assert_eq!(frame.ty, ty::PING);
                    conn.ok(frame.sync).await;
                });
                ping.unwrap();
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn rejects_wrong_name_and_untrusted_ca() {
        timeout(LIMIT, async {
            let server = FakeServer::new().await;
            let tls = acceptor(false);
            for (name, roots) in [("wrong.invalid", CA_CERT), ("localhost", CLIENT_CA)] {
                let options = server.options().tls(TlsOptions::new(name, roots).unwrap());
                let (client, handshake) = tokio::join!(Client::with_options(options), async {
                    tls.accept(server.accept_raw().await.stream).await
                });
                assert!(handshake.is_err());
                let Err(error @ Error::Tls { .. }) = client else {
                    panic!("expected TLS rejection")
                };
                assert!(!error.is_transient());
                assert!(std::error::Error::source(&error).is_some());
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn connect_timeout_includes_tls_handshake() {
        timeout(LIMIT, async {
            let server = FakeServer::new().await;
            let limit = Duration::from_millis(250);
            let options = server
                .options()
                .connect_timeout(limit)
                .tls(TlsOptions::new("localhost", CA_CERT).unwrap());
            let (result, _silent_peer) =
                tokio::join!(Client::with_options(options), server.accept_raw());
            assert!(matches!(result, Err(Error::Timeout(d)) if d == limit));
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn tls_rejects_a_plaintext_greeting() {
        timeout(LIMIT, async {
            let server = FakeServer::new().await;
            let options = server.options().tls(TlsOptions::new("localhost", CA_CERT).unwrap());
            let (result, _peer) = tokio::join!(Client::with_options(options), async {
                let mut conn = server.accept_raw().await;
                conn.write_greeting().await;
                conn
            });
            assert!(matches!(result, Err(Error::Tls { .. })));
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn uses_the_second_ca_in_a_bundle_and_sends_the_configured_name() {
        timeout(LIMIT, async {
            let server = FakeServer::new().await;
            let tls = acceptor(false);
            // The socket connects to 127.0.0.1, but the certificate names localhost.
            let bundle = [CLIENT_CA, CA_CERT].concat();
            let options = server.options().tls(TlsOptions::new("localhost", &bundle).unwrap());
            let (client, conn) = tokio::join!(Client::with_options(options), accept(&server, &tls));
            let _client = client.unwrap();
            assert_eq!(conn.stream.get_ref().1.server_name(), Some("localhost"));
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn mutual_tls_reauthenticates_on_reconnect() {
        timeout(LIMIT, async {
            let server = FakeServer::new().await;
            let identity =
                TlsOptions::with_client_auth("localhost", CA_CERT, CLIENT_CERT, CLIENT_KEY)
                    .unwrap();
            let options = reconnecting(&server).tls(identity);
            let tls = acceptor(true);
            let (client, conn) = tokio::join!(Client::with_options(options), accept(&server, &tls));
            let client = client.unwrap();
            let generation = client.schema_token().generation;
            drop(conn);

            // A fresh server configuration prevents session resumption.
            let replacement = acceptor(true);
            let mut conn = accept(&server, &replacement).await;
            let peer = conn.stream.get_ref().1.peer_certificates().unwrap();
            assert_eq!(peer[0], CertificateDer::from_pem_slice(CLIENT_CERT).unwrap());
            let (ping, ()) = tokio::join!(client.ping(), async {
                let frame = conn.next().await.unwrap();
                assert_eq!(frame.ty, ty::PING);
                conn.ok(frame.sync).await;
            });
            ping.unwrap();
            assert!(client.schema_token().generation > generation);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn large_round_trip_on_each_tls_version() {
        timeout(LIMIT, async {
            let server = FakeServer::new().await;
            let payload = "abc".repeat(1024 * 1024);
            for version in [&TLS12, &TLS13] {
                let tls = acceptor_with_versions(false, &[version]);
                let options = server.options().tls(TlsOptions::new("localhost", CA_CERT).unwrap());
                let (client, mut conn) =
                    tokio::join!(Client::with_options(options), accept(&server, &tls));
                let client = client.unwrap();
                assert_eq!(conn.stream.get_ref().1.protocol_version(), Some(version.version));
                let (reply, ()) =
                    tokio::join!(client.eval::<(String,)>("return ...", (&payload,)), async {
                        let frame = conn.next().await.unwrap();
                        assert_eq!(frame.ty, ty::EVAL);
                        // Echo IPROTO_TUPLE as IPROTO_DATA.
                        let (_, args) = frame
                            .body
                            .as_map()
                            .unwrap()
                            .iter()
                            .find(|(k, _)| k.as_u64() == Some(0x21))
                            .unwrap();
                        let mut body = vec![0x81, 0x30];
                        rmpv::encode::write_value(&mut body, args).unwrap();
                        conn.write_frame(0, frame.sync, &body).await;
                    });
                assert_eq!(reply.unwrap().0, payload);
            }
        })
        .await
        .unwrap();
    }

    // Test-only credentials for localhost. The CA private key was discarded.
    const CA_CERT: &[u8] = b"-----BEGIN CERTIFICATE-----
MIIBnTCCAUKgAwIBAgIUN3eX6mqJpwXrQmnxiN+tvMSJoUIwCgYIKoZIzj0EAwIw
GTEXMBUGA1UEAwwOdGFyYW50IHRlc3QgQ0EwIBcNMjAwMTAxMDAwMDAwWhgPMjA1
MDAxMDEwMDAwMDBaMBkxFzAVBgNVBAMMDnRhcmFudCB0ZXN0IENBMFkwEwYHKoZI
zj0CAQYIKoZIzj0DAQcDQgAEEh90fWLaLMAKUVRQ93Vy2N110yVCs0pCOo6ksrJO
JdIiz8TBNId2KKUDSBymwE6kHmeef14+q4Lnb+y0s+7XEKNmMGQwEgYDVR0TAQH/
BAgwBgEB/wIBADAOBgNVHQ8BAf8EBAMCAQYwHQYDVR0OBBYEFC9EwbSK8BSXb0np
El7ABNsDsPDyMB8GA1UdIwQYMBaAFC9EwbSK8BSXb0npEl7ABNsDsPDyMAoGCCqG
SM49BAMCA0kAMEYCIQCYCziymwpYP8QlMuU1/1RGnJein0rxeXAhTpwcyO2ylgIh
AOR3L3EFpTc3JZ+feoCm9sdbHLGlD0ay3CwMDymO1m5o
-----END CERTIFICATE-----
";

    const SERVER_CERT: &[u8] = b"-----BEGIN CERTIFICATE-----
MIIBvjCCAWSgAwIBAgIUQPjGMpIubH8W/8/ioxslKNzfsu0wCgYIKoZIzj0EAwIw
GTEXMBUGA1UEAwwOdGFyYW50IHRlc3QgQ0EwIBcNMjAwMTAxMDAwMDAwWhgPMjA1
MDAxMDEwMDAwMDBaMBQxEjAQBgNVBAMMCWxvY2FsaG9zdDBZMBMGByqGSM49AgEG
CCqGSM49AwEHA0IABOj1f2gt4RkeLPrHdr8i1TGQQ9quVIgEQ0XCX+kj1qrPB5V6
luONWaQCDWsQETgag8ppBKXRdHgGaHZ8TBoRXv+jgYwwgYkwDAYDVR0TAQH/BAIw
ADAOBgNVHQ8BAf8EBAMCB4AwHQYDVR0OBBYEFPQ7AyPo9Gp/dNBlpAMfgkAdDt0D
MB8GA1UdIwQYMBaAFC9EwbSK8BSXb0npEl7ABNsDsPDyMBQGA1UdEQQNMAuCCWxv
Y2FsaG9zdDATBgNVHSUEDDAKBggrBgEFBQcDATAKBggqhkjOPQQDAgNIADBFAiEA
s6IacVdAOLCKWzGYUH7iZSztUBUGqEJmI0eHaKGfaGgCIDMwmQeMbHKrnxcMHXW0
rqvuBR23ETE/7hURhbcVlyw1
-----END CERTIFICATE-----
";

    const SERVER_KEY: &[u8] = b"-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgCN7Q9NWI6Bdk46bW
yATeIPceBStmkPbNTRKo7Iv6I6+hRANCAATo9X9oLeEZHiz6x3a/ItUxkEParlSI
BENFwl/pI9aqzweVepbjjVmkAg1rEBE4GoPKaQSl0XR4Bmh2fEwaEV7/
-----END PRIVATE KEY-----
";

    const CLIENT_CA: &[u8] = b"-----BEGIN CERTIFICATE-----
MIIBqjCCAVCgAwIBAgIUU5ZLiEmZLGCJvZPsHYfe+/rzhEgwCgYIKoZIzj0EAwIw
IDEeMBwGA1UEAwwVdGFyYW50IGNsaWVudCB0ZXN0IENBMCAXDTIwMDEwMTAwMDAw
MFoYDzIwNTAwMTAxMDAwMDAwWjAgMR4wHAYDVQQDDBV0YXJhbnQgY2xpZW50IHRl
c3QgQ0EwWTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAARM+SNTSCAscgPf8maKvk3U
asSXIm1/xcdDOzBfwKuUMdSXxCK8u5TIooiyRQZx9G39UIndWr5POkp+OWez7Wgr
o2YwZDASBgNVHRMBAf8ECDAGAQH/AgEAMA4GA1UdDwEB/wQEAwIBBjAdBgNVHQ4E
FgQUvjh2umkwZ+y/7jx6pqWyybN6aF8wHwYDVR0jBBgwFoAUvjh2umkwZ+y/7jx6
pqWyybN6aF8wCgYIKoZIzj0EAwIDSAAwRQIgBgkG5pTo3ApSz2SHWf0L+Oo2RVG9
aubeu4gcI4wzFYICIQDXwRZfHd32WoOKEgE9sJSN0UL4Kw4KO+0NgesUK47DCw==
-----END CERTIFICATE-----
";

    const CLIENT_CERT: &[u8] = b"-----BEGIN CERTIFICATE-----
MIIBtTCCAVygAwIBAgIUCSPBkj8jauNCbAhyH6S4dFwCQ1swCgYIKoZIzj0EAwIw
IDEeMBwGA1UEAwwVdGFyYW50IGNsaWVudCB0ZXN0IENBMCAXDTIwMDEwMTAwMDAw
MFoYDzIwNTAwMTAxMDAwMDAwWjAdMRswGQYDVQQDDBJ0YXJhbnQgdGVzdCBjbGll
bnQwWTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAASrP41D4pbjXd/LQid8aOrMuEg0
QqXpzVk+AQFG/hpyQRbE5Cu+piuKe+kh6FNa2f6cG2wxXDmFJIcs2Ok6VUJUo3Uw
czAMBgNVHRMBAf8EAjAAMA4GA1UdDwEB/wQEAwIHgDAdBgNVHQ4EFgQUGTqhAJ0P
8NS6IJR3m7lzJ8K+M/UwHwYDVR0jBBgwFoAUvjh2umkwZ+y/7jx6pqWyybN6aF8w
EwYDVR0lBAwwCgYIKwYBBQUHAwIwCgYIKoZIzj0EAwIDRwAwRAIgUPiIVn9V6TZS
MILRd1JANouBDms9mFKGGbVLhWNgnRECICjwldjoQ8UAfc1E3TbwEwm5X1FkXPXO
/Lg9z34Lin2O
-----END CERTIFICATE-----
";

    const CLIENT_KEY: &[u8] = b"-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgRP+fYFPVSPUjps7m
SbLLokIDK2Q9PvgVYf3e4YH/XpyhRANCAASrP41D4pbjXd/LQid8aOrMuEg0QqXp
zVk+AQFG/hpyQRbE5Cu+piuKe+kh6FNa2f6cG2wxXDmFJIcs2Ok6VUJU
-----END PRIVATE KEY-----
";
}
