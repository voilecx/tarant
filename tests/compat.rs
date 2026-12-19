//! Basic features available even before name-addressed DML (2.10 and 2.11).
use std::time::Duration;

use tarant::{Client, ConnectOptions, Feature, Isolation};

#[tokio::test]
async fn negotiated_streams_calls_and_watchers() {
    let Ok(url) = std::env::var("TARANT_TEST_ADDR") else { return };
    let options = ConnectOptions::parse(&url).unwrap().request_timeout(Duration::from_secs(5));
    let client = Client::with_options(options).await.unwrap();
    let info = client.server_info();
    for feature in [Feature::Watchers, Feature::Streams, Feature::Transactions] {
        assert!(info.supports(feature), "{}: {feature:?}", info.version());
    }
    let (id,): (u64,) = client.call("box.session.id", ()).await.unwrap();
    let key = format!("tarant.test.compat.{id}");
    let (value,): (u64,) = client.eval("box.broadcast(...); return 42", (&key, id)).await.unwrap();
    assert_eq!(value, 42);
    let watcher = client.watch(&key).await.unwrap();
    assert_eq!(watcher.get::<u64>().unwrap(), id);
    drop(watcher);
    let _: (bool,) = client.eval("box.broadcast(...); return true", (&key,)).await.unwrap();
    let mut tx = client.stream();
    tx.begin(Isolation::Default).await.unwrap();
    let (active,): (bool,) = tx.eval("return box.is_in_txn()", ()).await.unwrap();
    assert!(active);
    tx.rollback().await.unwrap();
    client.close().await;
}
