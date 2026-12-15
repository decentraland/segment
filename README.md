# Segment


[![API](https://docs.rs/segment/badge.svg)](https://docs.rs/segment)

**This crate is an unofficial segment analytics client for Rust used by Meilisearch**
- For additional documentation about **segment** visit <https://segment.com/docs/sources/#server>
- For additional information about **Meilisearch** visit <https://github.com/meilisearch/meilisearch>

## Example usage(s)
```rust
use segment::{HttpClient, Client, AutoBatcher, Batcher};
use segment::message::{Track, User};
use serde_json::json;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let write_key = "YOUR_WRITE_KEY";

    let client = HttpClient::default();
    let batcher = Batcher::new(None);
    let mut batcher = AutoBatcher::new(client, batcher, write_key.to_string());

    // Pretend this is reading off of a queue, a file, or some other data
    // source.
    for i in 0..100 {
        let msg = Track {
            user: User::UserId { user_id: format!("user-{}", i) },
            event: "Example Event".to_owned(),
            properties: json!({
                "foo": format!("bar-{}", i),
            }),
            ..Default::default()
        };

        // An error here indicates a message is too large. In real life, you
        // would probably want to put this message in a deadletter queue or some
        // equivalent.
        batcher.push(msg).await.unwrap();
    }

    batcher.flush().await.unwrap();
}
```

or when you want to do struct to struct transformations

```rust
use segment::{HttpClient, Client};
use segment::message::{Track, Message, User};
use serde_json::json;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let write_key = "YOUR_WRITE_KEY";

    let client = HttpClient::default();
    client.send(write_key.to_string(), Message::from(Track {
        user: User::UserId { user_id: "some_user_id".to_owned() },
        event: "Example Event".to_owned(),
        properties: json!({
            "some property": "some value",
            "some other property": "some other value",
        }),
        ..Default::default()
    })).await.expect("could not send to Segment");
}

```

## Persistent queue

`queue::event_queue::PersistentAnalyticsEventQueue` keeps events in a SQLite file with one writer at a time: the file is
opened in exclusive locking mode with no busy timeout, so the first write holds the file lock until the connection closes
and any other connection fails at once with `SQLITE_BUSY` instead of waiting out a timeout. A row whose JSON does not
deserialize is removed on `peek`, so the queue moves past it. What to do with a locked, corrupt or unwritable file is left
to the consumer, which sees the `rusqlite::Error`.

On `wasm32` there is no SQLite: `queue::opfs::OpfsAnalyticsEventQueue` holds the events in memory and `snapshot()`
gives what to write to the origin's private file system, one snapshot at a time. Each write goes to one of two slot
files (`<name>.a`, `<name>.b`) framed with its sequence number and length, so a write cut short leaves the previous one,
and `open` reads the newest whole slot that deserializes. The crate builds for `wasm32` with `tokio` `sync` only; the
daemon runs there through `start_local`, on the JavaScript task queue, and each send times out after 15 s.

`queue::event_send_daemon::AnalyticsEventSendDaemon` retries a failed send with a delay that doubles up to 60 s and
retries a network failure silently. The string error callback given to `start` receives genuine
faults only: a row that was dropped because the API can never take it, or because it could not be read.

## CI

GitHub Actions is disabled for this repository (Settings → Actions → General → Disable actions).
No workflow has ever run here. The inherited workflows are kept unmodified under
`.github/workflows-disabled/` for reference; that path is not scanned by GitHub, so
restoring CI means moving them back to `.github/workflows/` and re-enabling the setting.

Changes are validated by the consumers that build this crate: `unity-explorer`
(RustSegment native plugin) and `launcher-rust`.

## License

<sup>
Licensed under <a href="LICENSE">MIT license</a>.
</sup>
