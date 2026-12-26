//! Integration tests against a real Tarantool.
//!
//! These are the tests that prove the wire format is right: unit tests can
//! only check that we encode what we *think* the protocol is. Point
//! `TARANT_TEST_ADDR` at an isolated, writable instance with MVCC and a
//! user able to run Lua and DDL. Use one instance per concurrent test run:
//! on 3.0 even unrelated DDL can abort transactions. Only opt into the
//! leadership test with `TARANT_TEST_DISPOSABLE=1` on a disposable standalone.
//!
//! ```sh
//! docker compose up --wait
//! TARANT_TEST_ADDR=tarantool://tarant:tarant@127.0.0.1:3301 cargo test --test live
//! ```

use std::time::Duration;

use serde::{Deserialize, Serialize};
use tarant::sql::Named;
use tarant::{
    Client, ConnectOptions, Datetime, Decimal, Error, ErrorCode, Feature, Interval, Isolation,
    Iter, RawTuple, TxOptions, Update, Uuid, Value,
};
use tokio::sync::RwLock;

/// A row of the space each test creates for itself.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct User {
    id: u64,
    name: String,
    age: u32,
}

/// Connect, or return `None` when no server is configured.
async fn client() -> Option<Client> {
    let url = std::env::var("TARANT_TEST_ADDR").ok()?;
    Some(Client::connect(&url).await.expect("connect to TARANT_TEST_ADDR"))
}

/// Use a fresh SQL/Lua identifier even after a failed run or a PID reuse.
async fn unique(client: &Client, label: &str) -> String {
    let (id,): (String,) = client.eval("return require('uuid').str()", ()).await.expect("uuid");
    format!("tarant_{label}_{}", id.replace('-', ""))
}

async fn with_space<F, Fut>(label: &str, body: F)
where
    F: FnOnce(Client, String) -> Fut + Send,
    Fut: Future<Output = ()> + Send + 'static,
{
    with_fixture(label, CREATE, DROP, body).await;
}

async fn with_fixture<F, Fut>(label: &str, create: &str, cleanup: &str, body: F)
where
    F: FnOnce(Client, String) -> Fut + Send,
    Fut: Future<Output = ()> + Send + 'static,
{
    let Some(client) = client().await else { return };
    let space = unique(&client, label).await;
    ddl(&client, create, &space).await.expect("create the test space");
    // Join before propagating a test panic so the fixture still gets dropped.
    let result = {
        let _schema_quiet = SCHEMA.read().await;
        tokio::spawn(body(client.clone(), space.clone())).await
    };
    ddl(&client, cleanup, &space).await.expect("drop the test space");
    result.expect("space test");
}

const CREATE: &str = "local name = ...
    local s = box.schema.space.create(name)
    s:format({{name='id', type='unsigned'},
              {name='name', type='string'},
              {name='age', type='unsigned'}})
    s:create_index('primary', {parts={'id'}})
    s:create_index('age', {parts={'age'}, unique=false})
    return {}";

const DROP: &str = "local name = ... box.space[name]:drop() return {}";

/// Keeps schema changes apart from running tests.
///
/// Under MVCC, Tarantool 3.0 aborts every open transaction when the schema
/// changes and rejects concurrent DDL with `TRANSACTION_CONFLICT`; later
/// releases queue it. So DDL takes the write side and a test body the read
/// side: bodies still run, and pipeline their requests, in parallel.
static SCHEMA: RwLock<()> = RwLock::const_new(());

async fn ddl(client: &Client, script: &str, space: &str) -> tarant::Result<()> {
    let _schema_exclusive = SCHEMA.write().await;
    client.eval::<Vec<Value>>(script, (space,)).await.map(drop)
}

#[tokio::test]
async fn handshake_reports_a_modern_server() {
    let Some(client) = client().await else { return };
    let info = client.server_info();
    assert!(info.version().starts_with('3'), "expected a 3.x server, got {}", info.version());
    assert!(info.supports(tarant::Feature::Watchers));
    assert!(info.supports(tarant::Feature::Transactions));
    assert!(info.supports(tarant::Feature::SpaceAndIndexNames));
    client.ping().await.expect("ping");
}

#[tokio::test]
async fn crud_round_trips_a_typed_tuple() {
    with_space("crud", |client, space| async move {
        let users = client.space::<User>(&space);
        let ann = User { id: 1, name: "ann".into(), age: 30 };

        users.insert(&ann).await.expect("insert");
        assert_eq!(users.get(1u64).await.expect("get"), Some(ann.clone()));
        assert_eq!(users.get(2u64).await.expect("get missing"), None);
        assert!(matches!(users.get(()).await, Err(Error::InvalidInput(_))));
        assert!(matches!(users.get(Vec::<u64>::new()).await, Err(Error::InvalidInput(_))));

        // A second insert of the same key is a typed, matchable rejection.
        let err = users.insert(&ann).await.expect_err("duplicate insert must fail");
        assert_eq!(err.as_server().map(tarant::ServerError::code), Some(ErrorCode::TUPLE_FOUND));
        assert!(!err.is_transient());

        // Replace overwrites; update mutates one field.
        users.replace(&User { id: 1, name: "ann".into(), age: 31 }).await.expect("replace");
        let updated = users.update(1u64, Update::new().add(3, 1)).await.expect("update");
        assert_eq!(updated.map(|u| u.age), Some(32));

        let removed = users.delete(1u64).await.expect("delete");
        assert_eq!(removed.map(|u| u.name), Some("ann".to_owned()));
        assert_eq!(users.get(1u64).await.expect("get after delete"), None);
    })
    .await;
}

#[tokio::test]
async fn exact_lookup_rejects_even_a_unique_prefix() {
    let create = "local name = ...
        local s = box.schema.space.create(name)
        s:create_index('primary', {parts={1,'unsigned',2,'unsigned'}})
        return {}";
    with_fixture("composite", create, DROP, |client, name| async move {
        let rows = client.space::<(u64, u64)>(&name);
        rows.insert(&(7, 9)).await.expect("insert");
        assert_eq!(rows.select(7).await.expect("prefix select"), [(7, 9)]);
        assert!(matches!(rows.get(7).await, Err(Error::InvalidInput(_))));
        assert!(matches!(rows.get((8,)).await, Err(Error::InvalidInput(_))));
        assert_eq!(rows.get((7, 9)).await.expect("complete key"), Some((7, 9)));
        assert_eq!(rows.get((7, 8)).await.expect("absent full key"), None);
        rows.insert(&(7, 11)).await.expect("insert newer row");
        rows.insert(&(8, 12)).await.expect("insert other prefix");
        assert_eq!(rows.select(7).iterator(Iter::Req).first().await.unwrap(), Some((7, 11)));
        assert_eq!(
            rows.select(7).iterator(Iter::Req).first_raw().await.unwrap(),
            rows.get_raw((7, 11)).await.unwrap()
        );
        assert_eq!(rows.select(7).offset(1).first().await.unwrap(), Some((7, 11)));
        assert_eq!(rows.select(7).offset(2).first().await.unwrap(), None);
        assert_eq!(rows.select(7).limit(0).first().await.unwrap(), None);
    })
    .await;
}

#[tokio::test]
async fn raw_tuple_keeps_non_utf8_strings_as_strings() {
    with_space("raw", |client, name| async move {
        let rows = client.space::<User>(&name);
        // [1, <MP_STR containing 0xff>, 30]: a serde Value round trip may
        // change this to MP_BIN, which a string field would reject.
        let tuple = RawTuple::from_bytes(&b"\x93\x01\xa1\xff\x1e"[..]).expect("raw tuple");
        rows.replace_raw(&tuple).await.expect("write raw tuple");
        let back = rows.get_raw(1).await.expect("read raw tuple").expect("row");
        assert_eq!(back.as_bytes(), tuple.as_bytes());
        let raw = client.space::<RawTuple>(&name);
        assert_eq!(raw.get_raw(2).await.unwrap(), None);
        assert_eq!(raw.select(1).limit(0).first_raw().await.unwrap(), None);
        assert_eq!(raw.index("age").select(30).first_raw().await.unwrap(), Some(tuple));
        assert_eq!(raw.index("age").select(30).offset(1).first_raw().await.unwrap(), None);
    })
    .await;
}

#[tokio::test]
async fn select_walks_a_secondary_index() {
    with_space("select", |client, space| async move {
        let users = client.space::<User>(&space);
        for (id, age) in [(1u64, 20u32), (2, 30), (3, 40), (4, 50)] {
            users.insert(&User { id, name: format!("u{id}"), age }).await.expect("insert");
        }

        let adults: Vec<User> =
            users.index("age").select(30u32).iterator(Iter::Ge).await.expect("select ge");
        assert_eq!(adults.iter().map(|u| u.age).collect::<Vec<_>>(), vec![30, 40, 50]);

        let all: Vec<User> = users.select(3).iterator(Iter::All).await.expect("ignore key");
        assert_eq!(all.iter().map(|u| u.id).collect::<Vec<_>>(), [1, 2, 3, 4]);
        let too_large = u64::from(u32::MAX) + 1;
        assert!(matches!(users.select(()).limit(too_large).await, Err(Error::InvalidInput(_))));
        assert!(matches!(
            users.select(()).limit(too_large).first().await,
            Err(Error::InvalidInput(_))
        ));
        let first = users.index("age").select(30).iterator(Iter::Ge).first().await.unwrap();
        assert_eq!(first.as_ref(), adults.first());
        assert!(matches!(users.select(()).offset(too_large).await, Err(Error::InvalidInput(_))));

        let limited: Vec<User> =
            users.select(()).iterator(Iter::All).limit(2).await.expect("select limited");
        assert_eq!(limited, all[..2]);

        let skipped: Vec<User> =
            users.select(()).iterator(Iter::All).offset(3).await.expect("select offset");
        assert_eq!(skipped, all[3..]);
    })
    .await;
}

#[tokio::test]
async fn pagination_walks_the_whole_space_by_cursor() {
    with_space("paginate", |client, space| async move {
        let users = client.space::<User>(&space);
        for id in 1u64..=10 {
            users
                .insert(&User { id, name: format!("u{id}"), age: 20 + u32::try_from(id).unwrap() })
                .await
                .expect("insert");
        }

        let mut seen = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let mut select = users.select(()).iterator(Iter::All).limit(3);
            if let Some(position) = &cursor {
                select = select.after(position);
            }
            let page = select.page().await.expect("page");
            if page.rows.is_empty() {
                assert!(page.position.is_none());
                break;
            }
            assert!(page.rows.len() <= 3);
            seen.extend(page.rows.iter().map(|u| u.id));
            assert!(seen.len() <= 10, "cursor repeated a page");
            cursor = page.position;
            if cursor.is_none() {
                break;
            }
        }
        assert_eq!(seen, (1u64..=10).collect::<Vec<_>>(), "every row exactly once, in order");
    })
    .await;
}

#[tokio::test]
async fn upsert_inserts_then_updates() {
    with_space("upsert", |client, space| async move {
        let users = client.space::<User>(&space);
        let seed = User { id: 7, name: "seed".into(), age: 1 };

        users.upsert(&seed, Update::new().add(3, 10)).await.expect("upsert insert");
        assert_eq!(users.get(7u64).await.expect("get").map(|u| u.age), Some(1));

        users.upsert(&seed, Update::new().add(3, 10)).await.expect("upsert update");
        assert_eq!(users.get(7u64).await.expect("get").map(|u| u.age), Some(11));
    })
    .await;
}

#[tokio::test]
async fn call_and_eval_carry_typed_arguments() {
    let Some(client) = client().await else { return };

    let (sum,): (i64,) = client.eval("local a, b = ... return a + b", (2, 3)).await.expect("eval");
    assert_eq!(sum, 5);

    let (greeting,): (String,) =
        client.eval("local who = ... return 'hello, ' .. who", ("world",)).await.expect("eval str");
    assert_eq!(greeting, "hello, world");

    let (min, max): (i64, i64) = client.eval("return 1, 9", ()).await.expect("eval multi");
    assert_eq!((min, max), (1, 9));
    assert_eq!(client.call_one::<u64>("math.abs", -5).await.unwrap(), 5);
    assert_eq!(client.eval_one::<Option<u64>>("return nil", ()).await.unwrap(), None);
    assert_eq!(client.eval_one::<(u32, u32)>("return {1,9}", ()).await.unwrap(), (1, 9));
    for expr in ["return", "return 1, 9"] {
        assert!(matches!(client.eval_one::<u64>(expr, ()).await, Err(Error::Decode(_))));
    }
    let mut tx = client.stream();
    tx.begin(Isolation::ReadConfirmed).await.unwrap();
    assert_eq!(tx.call_one::<u64>("math.abs", -9).await.unwrap(), 9);
    assert!(tx.eval_one::<bool>("return box.is_in_txn()", ()).await.unwrap());
    tx.rollback().await.unwrap();

    // A Lua error comes back as a matchable server error, not a panic.
    let err = client
        .eval::<Vec<tarant::Value>>("error('boom')", ())
        .await
        .expect_err("a raised Lua error must surface");
    let server = err.as_server().expect("a server error");
    assert!(server.message.contains("boom"), "message was {:?}", server.message);
}

#[tokio::test]
async fn unknown_space_is_a_typed_error() {
    let Some(client) = client().await else { return };
    let missing = client.space::<User>(unique(&client, "missing").await);
    let err = missing.get(1u64).await.expect_err("a missing space must fail");
    assert_eq!(err.as_server().map(tarant::ServerError::code), Some(ErrorCode::NO_SUCH_SPACE));
}

#[tokio::test]
async fn transactions_commit_and_roll_back() {
    with_space("tx", |client, space| async move {
        let users = client.space::<User>(&space);
        let insert = format!("box.space.{space}:insert{{...}} return {{}}");

        // Rolled back: nothing must survive.
        let mut tx = client.stream();
        let zero = TxOptions::new().timeout(Duration::ZERO);
        assert!(matches!(tx.begin(zero).await, Err(Error::InvalidInput(_))));
        tx.begin(Isolation::ReadConfirmed).await.expect("begin");
        assert!(matches!(tx.begin(Isolation::Default).await, Err(Error::InvalidInput(_))));
        let row = User { id: 99, name: "rolled-back".into(), age: 1 };
        tx.space::<User>(&space).insert(&row).await.expect("typed insert in transaction");
        assert_eq!(tx.space::<User>(&space).get(99).await.expect("read own insert"), Some(row));
        tx.rollback().await.expect("rollback");
        assert_eq!(users.get(99u64).await.expect("get after rollback"), None);

        // Committed: it must be visible to a plain read afterwards.
        let mut tx = client.stream();
        tx.begin(TxOptions::new().timeout(Duration::from_secs(5))).await.expect("begin");
        let _: Vec<Value> = tx.eval(&insert, (100u64, "committed", 2u32)).await.expect("insert");
        tx.commit().await.expect("commit");
        assert_eq!(
            users.get(100u64).await.expect("get after commit").map(|u| u.name),
            Some("committed".to_owned())
        );
    })
    .await;
}

#[tokio::test]
async fn dropping_managed_and_raw_transactions_fires_rollback() {
    with_space("abandoned", |client, space| async move {
        for managed in [true, false] {
            let mut tx = client.stream();
            if managed {
                tx.begin(Isolation::Default).await.expect("begin");
            } else {
                tx.execute("START TRANSACTION", ()).await.expect("raw SQL begin");
            }
            // An ordinary read outside the transaction cannot distinguish
            // rollback from a leaked transaction. Observe the trigger instead.
            let (session,): (u64,) = tx
                .eval(
                    "local name = ...
                 local storage = box.session.storage
                 storage.rollback = require('fiber').channel(1)
                 box.space[name]:insert{101, 'abandoned', 3}
                 box.on_rollback(function() storage.rollback:put(true, 0) end)
                 return box.session.id()",
                    (&space,),
                )
                .await
                .expect("install rollback witness");
            drop(tx);
            let (same_session, rolled_back): (u64, bool) = client
                .eval("return box.session.id(), box.session.storage.rollback:get(5) == true", ())
                .await
                .expect("observe rollback without disconnecting");
            assert_eq!(same_session, session);
            assert!(rolled_back, "no rollback trigger, managed={managed}");
        }
    })
    .await;
}

#[tokio::test]
async fn sql_rollback_conflict_must_not_turn_following_writes_into_autocommit() {
    with_space("conflict", |client, name| async move {
        let mut tx = client.stream();
        tx.begin(Isolation::Default).await.expect("begin");
        let insert = format!("INSERT OR ROLLBACK INTO {name} VALUES (?, 'test', 1)");
        tx.execute(&insert, 1).await.expect("first insert");
        let _: Vec<Value> = tx
            .eval(
                "local storage = box.session.storage
             box.on_rollback(function() storage.aborted = true end)
             return {}",
                (),
            )
            .await
            .expect("install rollback witness");
        let err = tx.execute(&insert, 1).await.expect_err("duplicate key");
        assert_eq!(err.as_server().map(tarant::ServerError::code), Some(ErrorCode::TUPLE_FOUND));
        let (aborted,): (bool,) = client
            .eval("return box.session.storage.aborted == true", ())
            .await
            .expect("inspect server rollback");
        assert!(aborted, "the SQL conflict must end the transaction before explicit cleanup");
        assert!(matches!(tx.execute(&insert, 2).await, Err(Error::TransactionAborted)));
        assert!(matches!(tx.commit().await, Err(Error::TransactionAborted)));
        tx.rollback().await.expect("clean up possibly aborted stream");
        let rows = client.space::<User>(&name);
        assert_eq!(
            rows.select(()).iterator(Iter::All).await.expect("read table"),
            Vec::<User>::new()
        );
    })
    .await;
}

#[tokio::test]
async fn watchers_receive_broadcasts() {
    let Some(client) = client().await else { return };
    let key = unique(&client, "watch").await;
    assert_eq!(client.watch_once::<String>(&key).await.expect("missing key"), None);
    let broadcast = "box.broadcast(...) return {}";
    let _: Vec<Value> = client.eval(broadcast, (&key, "first")).await.expect("broadcast first");
    assert_eq!(
        client.watch_once::<String>(&key).await.expect("watch_once").as_deref(),
        Some("first")
    );

    let mut watcher = client.watch(&key).await.expect("watch");
    assert_eq!(watcher.get::<String>().expect("first value"), "first");

    let _: Vec<Value> = client.eval(broadcast, (&key, "second")).await.expect("broadcast second");

    tokio::time::timeout(Duration::from_secs(5), watcher.changed())
        .await
        .expect("an update within 5s")
        .expect("watcher still live");
    assert_eq!(watcher.get::<String>().expect("second value"), "second");
    drop(watcher);
    let _: Vec<Value> = client.eval(broadcast, (&key,)).await.expect("clear broadcast");
}

#[tokio::test]
async fn concurrent_requests_share_one_connection() {
    let Some(client) = client().await else { return };
    // Exercise a fan-out of callers sharing one client. The scripted server
    // tests separately force out-of-order responses.
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0i64..64 {
        let client = client.clone();
        tasks.spawn(async move {
            let (doubled,): (i64,) =
                client.eval("local n = ... return n * 2", (n,)).await.expect("eval");
            (n, doubled)
        });
    }
    while let Some(result) = tasks.join_next().await {
        let (n, doubled) = result.expect("task");
        assert_eq!(doubled, n * 2, "reply {doubled} landed on the wrong request {n}");
    }
}

#[tokio::test]
async fn bad_credentials_fail_at_connect() {
    let Ok(url) = std::env::var("TARANT_TEST_ADDR") else { return };
    let options = ConnectOptions::parse(&url).expect("parse test URL");
    let Some(expected_user) = options.user_name().map(str::to_owned) else { return };
    Client::connect(&url).await.expect("original credentials must work");
    // Percent-decoding can only shorten a password. This is different even
    // for a passwordless user, without re-parsing or exposing the secret.
    let wrong = options.password("x".repeat(url.len() + 1));
    let err = Client::with_options(wrong).await.expect_err("wrong password must fail");
    let Error::Auth { user, .. } = err else {
        panic!("expected authentication failure, got {err:?}");
    };
    assert_eq!(user, expected_user);
}

/// A space whose fields are the four extension types.
const CREATE_TYPED: &str = "local name = ...
    local s = box.schema.space.create(name)
    s:format({{name='id', type='uuid'},
              {name='price', type='decimal'},
              {name='at', type='datetime'},
              {name='span', type='interval'}})
    s:create_index('primary', {parts={'id'}})
    s:create_index('price', {parts={'price'}, unique=false})
    return {}";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct TypedRow {
    id: Uuid,
    price: Decimal,
    at: Datetime,
    span: Interval,
}

#[tokio::test]
async fn extension_types_round_trip_through_a_space() {
    with_fixture("types", CREATE_TYPED, DROP, |client, space| async move {
        let row = TypedRow {
            id: "f6423bdf-b49e-4913-b361-0740c9702e4b".parse().unwrap(),
            price: "19.99".parse().unwrap(),
            at: Datetime::from_unix(1_700_000_000, 123_456_789).with_tz_offset(180),
            span: Interval::months(1) + Interval::days(-3),
        };
        let rows = client.space::<TypedRow>(&space);
        rows.insert(&row).await.expect("insert typed row");

        let back = rows.get(row.id).await.expect("get by uuid").expect("the row");
        assert_eq!(back, row);
        assert_eq!(back.at.tz_offset_minutes(), 180, "the zone survives the round trip");
        assert_eq!(back.price.to_string(), "19.99");

        let pricey: Vec<TypedRow> = rows
            .index("price")
            .select(Decimal::from(10u32))
            .iterator(Iter::Ge)
            .await
            .expect("select by decimal");
        assert_eq!(pricey.len(), 1);
        let cheap: Vec<TypedRow> = rows
            .index("price")
            .select(Decimal::from(20u32))
            .iterator(Iter::Ge)
            .await
            .expect("select");
        assert_eq!(cheap.len(), 0);

        // The server agrees on what it received.
        let (price, at, span): (String, String, String) = client
            .eval(
                "local name, id = ...
                 local t = box.space[name]:get(id)
                 return tostring(t.price), tostring(t.at), tostring(t.span)",
                (&space, row.id),
            )
            .await
            .expect("eval");
        assert_eq!(price, "19.99");
        assert_eq!(at, "2023-11-15T01:13:20.123456789+0300");
        assert_eq!(span, "+1 months, -3 days");

        // And SQL sees the same values through the same types.
        let via_sql = client
            .query::<(Uuid, Decimal)>(
                &format!("SELECT \"id\", \"price\" FROM SEQSCAN \"{space}\""),
                (),
            )
            .await
            .expect("sql over a formatted space");
        assert_eq!(via_sql.rows, vec![(row.id, row.price.clone())]);
    })
    .await;
}

#[tokio::test]
async fn sql_statements_query_execute_and_prepare() {
    let Some(client) = client().await else { return };
    let table = unique(&client, "sql").await;
    sql_ddl(
        &client,
        &format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY AUTOINCREMENT, name STRING NOT NULL, age INTEGER)"
        ),
    )
    .await
    .expect("create table");
    let result = {
        let _schema_quiet = SCHEMA.read().await;
        tokio::spawn(sql_round_trip(client.clone(), table.clone())).await
    };
    sql_ddl(&client, &format!("DROP TABLE {table}")).await.expect("drop table");
    result.expect("SQL test");
}

async fn sql_round_trip(client: Client, table: String) {
    let done = client
        .execute(
            &format!("INSERT INTO {table} (name, age) VALUES (?, ?), (?, ?)"),
            ("ann", 30, "bob", 17),
        )
        .await
        .expect("insert");
    assert_eq!(done.row_count, 2);
    assert_eq!(done.autoincrement_ids, vec![1, 2]);

    let adults = client
        .query::<(u64, String, i64)>(
            &format!("SELECT id, name, age FROM SEQSCAN {table} WHERE age >= :min ORDER BY id"),
            (Named("min", 18),),
        )
        .await
        .expect("query");
    assert_eq!(adults.rows, vec![(1, "ann".to_owned(), 30)]);
    // 3.x folds unquoted identifiers to lower case, 2.x to upper.
    let names: Vec<String> = adults.columns.iter().map(|c| c.name.to_lowercase()).collect();
    assert_eq!(names, ["id", "name", "age"]);
    assert_eq!(adults.columns[1].type_name, "string");

    // Asking for rows from a statement that has none is a decode error, not a panic.
    let err = client
        .query::<Value>(&format!("DELETE FROM {table} WHERE id = 99"), ())
        .await
        .expect_err("no result set");
    assert!(matches!(err, tarant::Error::Decode(_)), "got {err:?}");

    let select = format!("SELECT name FROM {table} WHERE id = ?");
    let by_id = client.prepare(&select).await.expect("prepare");
    assert_eq!(by_id.parameter_count(), 1);
    assert_eq!(by_id.columns()[0].name.to_lowercase(), "name");
    let bob = by_id.query::<(String,)>(2u64).await.expect("prepared query");
    assert_eq!(bob.rows, vec![("bob".to_owned(),)]);
    let rename = client
        .prepare(&format!("UPDATE {table} SET name = ? WHERE id = ?"))
        .await
        .expect("prepare");
    assert_eq!(rename.execute(("anna", 1u64)).await.expect("prepared execute").row_count, 1);
    assert_eq!(by_id.query::<(String,)>(1).await.expect("renamed").rows[0].0, "anna");

    // SQL inside a stream transaction rolls back with it.
    let mut tx = client.stream();
    tx.begin(Isolation::Default).await.expect("begin");
    tx.execute(&format!("INSERT INTO {table} (name, age) VALUES ('tmp', 1)"), ())
        .await
        .expect("tx insert");
    let inside = tx
        .query::<(u64,)>(&format!("SELECT COUNT(*) FROM SEQSCAN {table}"), ())
        .await
        .expect("tx count");
    assert_eq!(inside.rows[0].0, 3);
    assert_eq!(
        tx.execute_prepared(&rename, ("robert", 2u64)).await.expect("tx rename").row_count,
        1
    );
    let seen = tx.query_prepared::<(String,)>(&by_id, 2u64).await.expect("prepared in tx");
    assert_eq!(seen.rows[0].0, "robert");
    tx.rollback().await.expect("rollback");
    assert_eq!(by_id.query::<(String,)>(2).await.expect("rolled back").rows[0].0, "bob");
    rename.unprepare().await.expect("unprepare");
    let after = client
        .query::<(u64,)>(&format!("SELECT COUNT(*) FROM SEQSCAN {table}"), ())
        .await
        .expect("count");
    assert_eq!(after.rows[0].0, 2);
}

#[tokio::test]
async fn duplicate_prepares_share_a_registration_but_not_across_clients() {
    let Some(first) = client().await else { return };
    let other = client().await.expect("second connection");
    let _schema_quiet = SCHEMA.read().await;
    let sql = "SELECT 42 AS answer";
    let statement = first.prepare(sql).await.expect("prepare");
    let sibling = first.clone();
    let duplicate = sibling.prepare(sql).await.expect("prepare twice");
    let mut wrong = other.stream();
    assert!(matches!(
        wrong.query_prepared::<(u64,)>(&statement, ()).await,
        Err(Error::WrongConnection)
    ));
    assert!(matches!(wrong.execute_prepared(&statement, ()).await, Err(Error::WrongConnection)));
    let mut same = first.stream();
    let rows =
        same.query_prepared::<(u64,)>(&duplicate, ()).await.expect("clone shares connection");
    assert_eq!(rows.rows, [(42,)]);
    // No intervening EXECUTE: a lazy reprepare must not hide a premature release.
    statement.unprepare().await.expect("release one handle");
    duplicate.unprepare().await.expect("release the last handle");
}

#[tokio::test]
async fn mixed_parameters_keep_absolute_positions() {
    let Some(client) = client().await else { return };
    let _schema_quiet = SCHEMA.read().await;
    let sql = "SELECT ? AS a, :x AS b";
    let values = (9, Named("x", 7));
    let result = client.query::<(i64, i64)>(sql, values).await.expect("mixed text binds");
    assert_eq!(result.rows, [(9, 7)]);
    let statement = client.prepare(sql).await.expect("prepare mixed bindings");
    assert_eq!(statement.query::<(i64, i64)>(values).await.expect("mixed binds").rows, [(9, 7)]);
    let collision = statement.query::<Value>((Named("x", 7), 9)).await;
    assert!(matches!(collision, Err(Error::InvalidInput(_))), "{collision:?}");
    let reversed = client.prepare("SELECT :x AS a, ? AS b").await.expect("named first");
    assert_eq!(
        reversed.query::<(i64, i64)>((Named("x", 7), 9)).await.expect("bind").rows,
        [(7, 9)]
    );
}

#[tokio::test]
async fn sql_reports_descending_ids_and_wildcard_spans() {
    let create = "local name = ...
        local s = box.schema.space.create(name)
        s:format({{name='id', type='integer'}})
        local seq = box.schema.sequence.create(name, {step=-1})
        s:create_index('primary', {parts={'id'}, sequence=seq.id})
        return {}";
    let cleanup = "local name = ... box.space[name]:drop() box.sequence[name]:drop() return {}";
    with_fixture("descending", create, cleanup, |client, name| async move {
        let done = client
            .execute(&format!("INSERT INTO {name} VALUES (NULL), (NULL)"), ())
            .await
            .expect("insert");
        assert_eq!(done.autoincrement_ids, [-1, -2]);
        let sql = format!("SELECT * FROM {name} WHERE id = -2");
        client
            .execute("SET SESSION \"sql_full_metadata\" = false", ())
            .await
            .expect("disable metadata");
        let ordinary = client.query::<(i64,)>(&sql, ()).await.expect("short metadata");
        assert_eq!(ordinary.rows, [(-2,)]);
        assert_eq!(ordinary.columns[0].span, None);
        client
            .execute("SET SESSION \"sql_full_metadata\" = true", ())
            .await
            .expect("enable metadata");
        let full = client.query::<(i64,)>(&sql, ()).await.expect("full metadata");
        assert_eq!(full.columns[0].span.as_deref(), Some("id"));
    })
    .await;
}

/// Schema changes through SQL take the same lock as [`ddl`].
async fn sql_ddl(client: &Client, sql: &str) -> tarant::Result<()> {
    let _schema_exclusive = SCHEMA.write().await;
    client.execute(sql, ()).await.map(drop)
}

async fn synchronous_insert(client: &Client, space: &str) -> tarant::Result<()> {
    let mut tx = client.stream();
    tx.begin(TxOptions::new().synchronous()).await?;
    tx.space::<User>(space).insert(&User { id: 1, name: "sync".into(), age: 1 }).await?;
    tx.commit().await
}

#[tokio::test]
async fn synchronous_transactions_commit_with_a_quorum_of_one() {
    if std::env::var("TARANT_TEST_DISPOSABLE").as_deref() != Ok("1") {
        return;
    }
    let Some(client) = client().await else { return };
    if !client.server_info().supports(Feature::IsSync) {
        return;
    }
    let _exclusive = SCHEMA.write().await;
    // Refuse an elected, replicated or already-owned instance. Recheck in
    // the same server request that promotes, not just before the first write.
    let unowned = "local promote = ...
        local info = box.info.synchro
        assert(box.cfg.election_mode == 'off' and not box.info.ro)
        assert(box.space._cluster:len() == 1)
        assert(info.quorum == 1 and info.queue.owner == 0)
        assert(info.queue.len == 0 and not info.queue.busy)
        for id in pairs(box.info.replication) do assert(id == box.info.id) end
        if promote then box.ctl.promote() end
        return box.info.synchro.queue.term";
    let _: (u64,) = client.eval(unowned, false).await.expect("unclaimed standalone");
    let space = unique(&client, "sync").await;
    let _: Vec<Value> = client.eval(CREATE, (&space,)).await.expect("create");
    // On an ordinary replicated space, omitting IS_SYNC would commit here.
    let denied = synchronous_insert(&client, &space).await.expect_err("unclaimed queue");
    assert_eq!(denied.as_server().map(tarant::ServerError::code), Some(ErrorCode(227)));
    let (term,): (u64,) = client.eval(unowned, true).await.expect("promote");
    // Defer assertions until after cleanup, including when BEGIN/DML/COMMIT failed.
    let result = {
        let client = client.clone();
        let space = space.clone();
        tokio::spawn(async move { synchronous_insert(&client, &space).await }).await
    };
    let demotion = client
        .eval::<Vec<Value>>(
            "local term = ...
         local q = box.info.synchro.queue
         assert(box.cfg.election_mode == 'off' and q.owner == box.info.id and q.term == term)
         box.ctl.demote()
         assert(box.info.synchro.queue.owner == 0)
         return {}",
            term,
        )
        .await;
    let row = client.space::<User>(&space).get(1).await;
    let _: Vec<Value> = client.eval(DROP, (&space,)).await.expect("drop");
    demotion.expect("demote only the term we claimed");
    result.expect("promoted transaction task").expect("synchronous commit with quorum one");
    assert_eq!(row.expect("get").expect("committed row").name, "sync");
}

#[tokio::test]
async fn pagination_resumes_after_a_tuple() {
    with_space("after_tuple", |client, space| async move {
        let users = client.space::<User>(&space);
        for id in 1u64..=5 {
            users.insert(&User { id, name: format!("u{id}"), age: 20 }).await.expect("insert");
        }
        let first: Vec<User> = users.select(()).iterator(Iter::All).limit(2).await.expect("first");
        let rest: Vec<User> =
            users.select(()).iterator(Iter::All).after_tuple(&first[1]).await.expect("rest");
        assert_eq!(rest.iter().map(|u| u.id).collect::<Vec<_>>(), [3, 4, 5]);
    })
    .await;
}

// One schema and one record batch from Tarantool 3.4's
// test/box-luatest/gh_10508_iproto_insert_arrow_test.lua, plus the IPC end marker.
const ARROW: &[u8] = b"\
    \xff\xff\xff\xff\x70\x00\x00\x00\x04\x00\x00\x00\x9e\xff\xff\xff\
    \x04\x00\x01\x00\x04\x00\x00\x00\xb6\xff\xff\xff\x0c\x00\x00\x00\
    \x04\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x04\x00\x00\x00\
    \xda\xff\xff\xff\x14\x00\x00\x00\x02\x02\x00\x00\x04\x00\x00\x00\
    \xf0\xff\xff\xff\x40\x00\x00\x00\x01\x00\x00\x00\x61\x00\x00\x00\
    \x06\x00\x08\x00\x04\x00\x0c\x00\x10\x00\x04\x00\x08\x00\x09\x00\
    \x0c\x00\x0c\x00\x0c\x00\x00\x00\x04\x00\x00\x00\x08\x00\x0a\x00\
    \x0c\x00\x04\x00\x06\x00\x08\x00\xff\xff\xff\xff\x88\x00\x00\x00\
    \x04\x00\x00\x00\x8a\xff\xff\xff\x04\x00\x03\x00\x10\x00\x00\x00\
    \x08\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\xac\xff\xff\xff\
    \x01\x00\x00\x00\x00\x00\x00\x00\x34\x00\x00\x00\x08\x00\x00\x00\
    \x00\x00\x00\x00\x02\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
    \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
    \x08\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\
    \x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
    \x0a\x00\x14\x00\x04\x00\x0c\x00\x10\x00\x0c\x00\x14\x00\x04\x00\
    \x06\x00\x08\x00\x0c\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\
    \xff\xff\xff\xff\x00\x00\x00\x00";

#[tokio::test]
async fn arrow_protocol_support_does_not_imply_memtx_ingestion() {
    with_space("arrow", |client, space| async move {
        let rows = client.space::<User>(&space);
        if !client.server_info().supports(Feature::InsertArrow) {
            assert!(matches!(rows.insert_arrow(ARROW).await, Err(Error::Unsupported(_))));
            return;
        }
        assert!(matches!(
            rows.insert_arrow(&[0xde, 0xad, 0xbe, 0xef]).await,
            Err(Error::InvalidInput(_))
        ));
        // CE can reject Arrow before engine dispatch. A missing mandatory
        // field (69) or malformed MessagePack (20) is not a capability error.
        let err = rows.insert_arrow(ARROW).await.expect_err("memtx has no Arrow engine");
        let server = err.as_server().expect("server rejection");
        assert_eq!(server.code(), ErrorCode::UNSUPPORTED, "{server:?}");
        assert!(
            matches!(
                server.message.as_str(),
                "memtx does not support arrow format" | "CE version does not support arrow format"
            ),
            "{server:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn pushes_arrive_before_the_return_value() {
    let Some(client) = client().await else { return };
    let mut call = client
        .eval_with_pushes::<(String,)>(
            "for i = 1, 3 do box.session.push(i * 10) end return 'done'",
            (),
        )
        .await
        .expect("start");
    let mut seen = Vec::new();
    while let Some(value) = call.next_push::<u64>().await.expect("push") {
        seen.push(value);
    }
    assert_eq!(seen, [10, 20, 30]);
    let (result,) = call.finish().await.expect("finish");
    assert_eq!(result, "done");
}
