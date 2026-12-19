//! Integration tests against `tarantool/queue` 1.5 on a standalone RW instance.
//!
//! With `TARANT_TEST_ADDR` set, an unavailable module skips the tests unless
//! `TARANT_TEST_QUEUE=1` requires it. The user needs Lua and DDL privileges.
//! The module is available through `package.loaded.queue` after `require`,
//! so no application global needs to be installed or replaced.
//!
//! At the default session TTR, disconnecting the *last* connection to a
//! queue session releases its tasks. Another connection sharing the UUID
//! keeps the session alive, as can a positive session TTR after disconnect.

use std::collections::BTreeMap;

use tarant::{Client, Value};
use tokio::sync::Mutex;

/// A normalised queue task as it crosses the wire: `[id, state, data]`.
type Task = (u64, String, String);

// Loading the module and creating tubes both perform DDL. In particular,
// the two test runtimes must not race to initialise queue's system spaces.
static QUEUE: Mutex<()> = Mutex::const_new(());

async fn connect() -> Client {
    let url = std::env::var("TARANT_TEST_ADDR").expect("TARANT_TEST_ADDR is required");
    Client::connect(&url).await.expect("connect to TARANT_TEST_ADDR")
}

struct Tube {
    name: String,
}

impl Tube {
    async fn create() -> Option<(Client, Self)> {
        let required = std::env::var("TARANT_TEST_QUEUE").as_deref() == Ok("1");
        if !required && std::env::var_os("TARANT_TEST_ADDR").is_none() {
            return None;
        }
        let client = connect().await;
        let (loaded, reason): (bool, String) = client
            .eval(
                "local ok, mod = pcall(require, 'queue')
                 return ok, ok and '' or tostring(mod)",
                (),
            )
            .await
            .expect("require queue");
        if !loaded {
            assert!(!required, "require('queue') failed: {reason}");
            eprintln!("skipping: require('queue') failed: {reason}");
            return None;
        }
        let (state,): (String,) =
            client.call("package.loaded.queue.state", ()).await.expect("state");
        assert_eq!(state, "RUNNING", "queue must be running on a RW instance");

        // create_tube returns a live Lua object, not a serialisable value.
        // Use an alphanumeric Lua identifier of at most 32 characters. Never
        // recreate an old tube, even one whose backing space has vanished.
        let (name,): (String,) = client
            .eval(
                "local q = require('queue')
                 local name = 'q' .. require('uuid').str():gsub('-', ''):sub(1, 31)
                 assert(not box.space[name] and not box.space._queue:get(name))
                 assert(q.create_tube(name, 'fifottl', {temporary = true}))
                 return name",
                (),
            )
            .await
            .expect("create unique tube");
        Some((client, Self { name }))
    }

    fn method(&self, op: &str) -> String {
        format!("package.loaded.queue.tube.{}:{op}", self.name)
    }

    async fn put(&self, client: &Client, data: &str, options: Value) -> Task {
        let (task,): (Task,) =
            client.call(&self.method("put"), (data, options)).await.expect("put");
        task
    }

    async fn take(&self, client: &Client) -> Task {
        let (task,): (Task,) =
            client.call(&self.method("take"), (0,)).await.expect("take ready task");
        task
    }

    async fn task_op(&self, client: &Client, op: &str, id: u64) -> Task {
        let (task,): (Task,) = client.call(&self.method(op), (id,)).await.expect(op);
        assert_eq!(task.0, id, "{op} returned the wrong task");
        task
    }

    async fn remove(&self, client: &Client) {
        let _: Vec<Value> = client.call(&self.method("drop"), ()).await.expect("drop tube");
    }
}

#[tokio::test]
async fn fifottl_lifecycle() {
    let _exclusive = QUEUE.lock().await;
    let Some((client, tube)) = Tube::create().await else { return };

    let options = Value::Map(vec![("ttl".into(), 60.into()), ("pri".into(), 1.into())]);
    let (id, state, data) = tube.put(&client, "hello", options).await;
    assert_eq!(state, "r", "a freshly put task is ready");
    assert_eq!(data, "hello");
    assert_eq!(tube.take(&client).await, (id, "t".into(), data));
    assert_eq!(tube.task_op(&client, "ack", id).await.1, "-");

    let (id, ..) = tube.put(&client, "release-me", Value::Map(vec![])).await;
    assert_eq!(tube.take(&client).await.0, id);
    assert_eq!(tube.task_op(&client, "release", id).await.1, "r");
    assert_eq!(tube.take(&client).await, (id, "t".into(), "release-me".into()));
    tube.task_op(&client, "ack", id).await;

    let (id, ..) = tube.put(&client, "bury-me", Value::Map(vec![])).await;
    assert_eq!(tube.take(&client).await.0, id);
    assert_eq!(tube.task_op(&client, "bury", id).await.1, "!");
    let (kicked,): (u64,) = client.call(&tube.method("kick"), (10u64,)).await.expect("kick");
    assert_eq!(kicked, 1, "kick digs out the one buried task");
    assert_eq!(tube.take(&client).await.0, id);
    tube.task_op(&client, "ack", id).await;

    let (id, ..) = tube.put(&client, "delete-me", Value::Map(vec![])).await;
    tube.task_op(&client, "delete", id).await;
    let empty: Vec<Option<Task>> =
        client.call(&tube.method("take"), (0,)).await.expect("empty take");
    assert!(empty.is_empty() || empty == [None]);

    let (statistics,): (BTreeMap<String, Value>,) =
        client.call("package.loaded.queue.statistics", (&tube.name,)).await.expect("statistics");
    assert!(statistics.contains_key("tasks"), "statistics reports task counts");
    assert!(statistics.contains_key("calls"), "statistics reports call counts");
    tube.remove(&client).await;
}

async fn identify(client: &Client, uuid: &Value) {
    // MP_BIN decodes to varbinary on 3.x. queue.identify calls uuid.frombin,
    // which accepts a Lua byte string, not varbinary or a printable UUID.
    let (joined,): (bool,) = client
        .eval(
            "local uuid = tostring(...)
             return require('queue').identify(uuid) == uuid",
            (uuid,),
        )
        .await
        .expect("join queue session");
    assert!(joined);
}

#[tokio::test]
async fn reconnect_can_resume_a_shared_queue_session() {
    let _exclusive = QUEUE.lock().await;
    let Some((consumer, tube)) = Tube::create().await else { return };
    let (connection, uuid): (u64, Value) = consumer
        .eval(
            "local id = require('queue').identify()
             return box.session.id(), require('varbinary').new(id)",
            (),
        )
        .await
        .expect("save queue UUID as bytes");
    assert!(matches!(&uuid, Value::Binary(bytes) if bytes.len() == 16));
    let (id, ..) = tube.put(&consumer, "resume-me", Value::Map(vec![])).await;
    assert_eq!(tube.take(&consumer).await.0, id);

    // Keep the logical session alive without changing instance-wide queue.cfg.
    let keeper = connect().await;
    identify(&keeper, &uuid).await;
    consumer.close().await;
    let (closed,): (bool,) = keeper
        .eval(
            "local id = ...
             local fiber = require('fiber')
             local deadline = fiber.clock() + 5
             while box.session.exists(id) and fiber.clock() < deadline do fiber.sleep(0.01) end
             return not box.session.exists(id)",
            connection,
        )
        .await
        .expect("wait for physical disconnect");
    assert!(closed, "the original consumer is still connected");

    let reconnected = connect().await;
    let err = reconnected
        .call::<(Task,)>(&tube.method("ack"), (id,))
        .await
        .expect_err("unrelated session");
    assert!(err.as_server().expect("queue rejection").message.contains("Task was not taken"));
    identify(&reconnected, &uuid).await;
    assert_eq!(tube.task_op(&reconnected, "ack", id).await.1, "-");
    tube.remove(&reconnected).await;
}
