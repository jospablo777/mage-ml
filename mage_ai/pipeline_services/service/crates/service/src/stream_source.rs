//! A stream's source and its read in flight. The driver's loop used to start a read on
//! every turn and drop it whenever its one-second ticker or any message came first, so a
//! source call longer than a second never finished: a PostgreSQL source reached over TLS at
//! 200 ms round trips took 1.2 s to connect and never started, and a connect dropped while
//! PostgreSQL made its slot left the slot half made (I-360). The read now stays in flight
//! across the loop's turns. It is dropped only for a call that needs the source at once
//! (commit, pause, resume, revoke, close), as before, so a commit never waits for a read.

use std::collections::BTreeMap;
use std::sync::Arc;

use mage_stream_ports::unwind::{connector_call, unwinding};
use mage_stream_ports::{
    AckKind, BoxFuture, Commit, CommitOutcome, ConnectorError, PartitionId, Source,
    SourceCapabilities, SourceEvent, TableCopy,
};
use tokio::sync::{Mutex, MutexGuard};

type Answer = Result<SourceEvent, ConnectorError>;

pub(crate) struct SourceSlot {
    /// Locked by the read in flight; free otherwise.
    source: Arc<Mutex<Box<dyn Source>>>,
    read: Option<BoxFuture<'static, Answer>>,
    capabilities: SourceCapabilities,
    reconnects: bool,
    /// The source's progress when it was last free, shown while it reads.
    lag: BTreeMap<u32, i64>,
    copy: Vec<TableCopy>,
    caught_up: Option<i64>,
}

impl SourceSlot {
    pub(crate) fn new(source: Box<dyn Source>) -> SourceSlot {
        let mut slot = SourceSlot {
            capabilities: source.capabilities(),
            reconnects: source.reconnects(),
            source: Arc::new(Mutex::new(source)),
            read: None,
            lag: BTreeMap::new(),
            copy: Vec::new(),
            caught_up: None,
        };
        slot.observe();
        slot
    }

    /// The source's next answer. Cancel safe: dropped before it is ready, the read goes on
    /// at the next call.
    pub(crate) async fn next(&mut self) -> Answer {
        let source = &self.source;
        let read = self.read.get_or_insert_with(|| {
            let source = Arc::clone(source);
            Box::pin(async move {
                let mut source = source.lock_owned().await;
                // The call inside the async block: a source that panics making its future
                // is caught too.
                connector_call("the source", async { source.next_event().await }).await
            })
        });
        let answer = read.await;
        self.read = None;
        self.observe();
        answer
    }

    /// The source for a call that cannot wait: the read in flight, if any, is dropped, and
    /// a source must expect that at any await of its read.
    pub(crate) fn now(&mut self) -> MutexGuard<'_, Box<dyn Source>> {
        self.read = None;
        self.source
            .try_lock()
            .expect("only the read in flight holds the source")
    }

    fn observe(&mut self) {
        if let Ok(source) = self.source.try_lock() {
            self.lag = source.lag();
            self.copy = source.copy_progress();
            self.caught_up = source.caught_up();
        }
    }

    pub(crate) fn capabilities(&self) -> &SourceCapabilities {
        &self.capabilities
    }

    pub(crate) fn reconnects(&self) -> bool {
        self.reconnects
    }

    pub(crate) fn lag(&mut self) -> BTreeMap<u32, i64> {
        self.observe();
        self.lag.clone()
    }

    pub(crate) fn copy_progress(&mut self) -> Vec<TableCopy> {
        self.observe();
        self.copy.clone()
    }

    pub(crate) fn caught_up(&mut self) -> Option<i64> {
        self.observe();
        self.caught_up
    }

    pub(crate) async fn close(mut self) {
        let mut source = self.now();
        let _ = unwinding(async { source.close().await }).await;
    }
}

/// What `StreamParts::source` holds once the driver has moved the source into its slot.
/// Nothing calls it.
pub(crate) struct Lent;

impl Source for Lent {
    fn next_event(&mut self) -> BoxFuture<'_, Answer> {
        Box::pin(async { Ok(SourceEvent::End) })
    }
    fn commit<'a>(&'a mut self, _commits: &'a [Commit]) -> BoxFuture<'a, CommitOutcome> {
        Box::pin(async { CommitOutcome::Stale })
    }
    fn pause(&mut self, _partition: PartitionId) {}
    fn resume(&mut self, _partition: PartitionId) {}
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            replayable: false,
            ordered: true,
            ack_kind: AckKind::Offset,
            max_instances: None,
            needs_keepalive: false,
            durable_positions: false,
        }
    }
    fn close(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}
