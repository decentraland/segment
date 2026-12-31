//! A queue kept in memory and saved to the origin's private file system (OPFS), for `wasm32`, where
//! SQLite is not available.

use std::{
    io,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
};

use futures_lite::io::{AsyncReadExt, AsyncWriteExt};

use super::{
    event_queue::{
        AnalyticsEvent, AnalyticsEventQueue, EnqueError, InMemoryAnalyticsEventQueue, PeekError,
        StoreError,
    },
    slots,
};
use crate::Message;

/// The latest whole write, whether the queue changed since it, and whether a snapshot is out.
#[derive(Default)]
struct SaveState {
    seq: AtomicU64,
    unsaved: AtomicBool,
    in_flight: AtomicBool,
}

/// [`InMemoryAnalyticsEventQueue`] that [`snapshot`](Self::snapshot) saves to the file `name`
/// in the origin's private file system, whole or not at all (two slots written in turn).
pub struct OpfsAnalyticsEventQueue {
    events: InMemoryAnalyticsEventQueue,
    name: String,
    state: Arc<SaveState>,
}

impl OpfsAnalyticsEventQueue {
    /// The queue the newest whole write of `name` that deserializes holds, oldest messages first,
    /// capped at `event_count_limit`; empty when there is none.
    pub async fn open(name: &str, event_count_limit: u32) -> io::Result<Self> {
        let mut events = InMemoryAnalyticsEventQueue::new(event_count_limit);
        let (seq, saved) = slots::newest_readable(&read_slots(name).await?, |contents| {
            serde_json::from_str::<Vec<Message>>(contents).ok()
        });
        for message in saved.unwrap_or_default() {
            // an id overflow cannot happen on a capped queue
            let _ = events.enque(message);
        }
        Ok(Self {
            events,
            name: name.to_owned(),
            state: Arc::new(SaveState {
                seq: AtomicU64::new(seq),
                unsaved: AtomicBool::new(false),
                in_flight: AtomicBool::new(false),
            }),
        })
    }

    /// The queue's messages to write, when it changed since the latest write began. `None` when it
    /// did not, or while an earlier snapshot is out: one snapshot at a time, so writes land in the
    /// order they were taken, and the change waits for the next call after it.
    pub fn snapshot(&self) -> Option<OpfsSnapshot> {
        if self.state.in_flight.swap(true, Ordering::Relaxed) {
            return None;
        }
        if !self.state.unsaved.swap(false, Ordering::Relaxed) {
            self.state.in_flight.store(false, Ordering::Relaxed);
            return None;
        }
        let messages: Vec<&Message> = self.events.messages().collect();
        Some(OpfsSnapshot {
            name: self.name.clone(),
            contents: serde_json::to_vec(&messages).expect("messages serialize"),
            state: self.state.clone(),
            written: false,
        })
    }

    fn changed(&self) {
        self.state.unsaved.store(true, Ordering::Relaxed);
    }
}

impl AnalyticsEventQueue for OpfsAnalyticsEventQueue {
    fn enque(&mut self, msg: Message) -> Result<(), EnqueError> {
        self.events.enque(msg)?;
        self.changed();
        Ok(())
    }

    fn peek(&mut self) -> Result<Option<AnalyticsEvent>, PeekError> {
        self.events.peek()
    }

    fn consume(&mut self, id: u64) -> Result<(), StoreError> {
        self.events.consume(id)?;
        self.changed();
        Ok(())
    }

    fn count(&self) -> Result<u64, StoreError> {
        self.events.count()
    }
}

/// The contents of an [`OpfsAnalyticsEventQueue`] at one moment, to write. Dropped unwritten (a
/// failed or cancelled write included), the queue counts as changed again.
pub struct OpfsSnapshot {
    name: String,
    contents: Vec<u8>,
    state: Arc<SaveState>,
    written: bool,
}

impl OpfsSnapshot {
    /// Writes the contents to the slot that does not hold the latest whole write. On failure the
    /// next write goes to the same slot.
    pub async fn write(mut self) -> io::Result<()> {
        let seq = self.state.seq.load(Ordering::Relaxed) + 1;
        let result = async {
            let mut file = web_fs::File::create(slots::slot_name(&self.name, seq)).await?;
            file.write_all(&slots::frame(seq, &self.contents)).await?;
            file.flush().await
        }
        .await;
        if result.is_ok() {
            self.state.seq.store(seq, Ordering::Relaxed);
            self.written = true;
        }
        result
    }
}

impl Drop for OpfsSnapshot {
    fn drop(&mut self) {
        if !self.written {
            self.state.unsaved.store(true, Ordering::Relaxed);
        }
        self.state.in_flight.store(false, Ordering::Relaxed);
    }
}

/// The bytes of each slot of `name` that exists.
async fn read_slots(name: &str) -> io::Result<Vec<Vec<u8>>> {
    let mut found = Vec::new();
    for slot in slots::slot_names(name) {
        let mut file = match web_fs::File::open(&slot).await {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).await?;
        found.push(bytes);
    }
    Ok(found)
}
