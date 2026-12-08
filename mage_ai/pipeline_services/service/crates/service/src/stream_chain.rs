//! A stream whose blocks mix Python and Rust, as a [`TransformSession`]: each run of blocks
//! in one language is its own session (a Python worker, a Rust program), and each takes the
//! messages of the run's last block before it. Sinks get the messages of the block they
//! follow, whichever run it is in.
//!
//! Messages that fail on their own are found in the first run only: later runs take messages
//! that are not the batch's own, so their failure fails the batch.

use std::collections::{BTreeMap, BTreeSet};

use mage_stream_ports::{
    BoxFuture, RecordBatch, TransformError, TransformOutput, TransformSession, envelope_schema,
};

pub struct ChainedSession {
    /// Each run's session and the uuid of its last block.
    runs: Vec<(Box<dyn TransformSession>, String)>,
    /// The blocks whose messages the sinks write.
    wanted: BTreeSet<String>,
    /// The stream's broadcast values: each run takes the batch's values from one snapshot.
    broadcast: Option<std::sync::Arc<crate::broadcast::Broadcast>>,
}

impl ChainedSession {
    pub fn new(
        runs: Vec<(Box<dyn TransformSession>, String)>,
        wanted: BTreeSet<String>,
        broadcast: Option<std::sync::Arc<crate::broadcast::Broadcast>>,
    ) -> ChainedSession {
        ChainedSession {
            runs,
            wanted,
            broadcast,
        }
    }
}

impl TransformSession for ChainedSession {
    fn transform(
        &mut self,
        batch: RecordBatch,
    ) -> BoxFuture<'_, Result<TransformOutput, TransformError>> {
        Box::pin(async move {
            // A timer batch goes to every run, after the messages of the run before, so each
            // run's due timers fire.
            let tick = mage_stream_ports::read_envelope(&batch)
                .ok()
                .and_then(|envelopes| envelopes.into_iter().find(mage_stream_ports::is_timer_tick));
            let _pinned = self
                .broadcast
                .as_ref()
                .map(super::broadcast::Broadcast::pin);
            let mut broadcast = None;
            let mut input = batch;
            let mut outputs = BTreeMap::new();
            let mut row_errors = Vec::new();
            let mut blocks = Vec::new();
            for (index, (session, last)) in self.runs.iter_mut().enumerate() {
                let rows_in = input.num_rows() as u64;
                let started = std::time::Instant::now();
                let output = session.transform(input).await?;
                if index == 0 {
                    row_errors = output.row_errors;
                }
                broadcast = broadcast.or(output.broadcast);
                let next = output
                    .outputs
                    .get(last.as_str())
                    .cloned()
                    .unwrap_or_else(|| RecordBatch::new_empty(envelope_schema()));
                if output.blocks.is_empty() {
                    // A run that times no block on its own (Rust, R) counts as its last block.
                    blocks.push(mage_stream_ports::BlockStats {
                        block: last.clone(),
                        messages_in: rows_in,
                        messages_out: next.num_rows() as u64,
                        micros: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
                    });
                } else {
                    blocks.extend(output.blocks);
                }
                for (block, messages) in output.outputs {
                    if self.wanted.contains(&block) {
                        outputs.insert(block, messages);
                    }
                }
                if let Some(tick) = &tick {
                    input = with_tick(&next, tick).map_err(TransformError::Protocol)?;
                    continue;
                }
                if next.num_rows() == 0 {
                    // Nothing goes on: the later blocks make nothing of this batch.
                    break;
                }
                input = next;
            }
            Ok(TransformOutput {
                outputs,
                row_errors,
                blocks,
                broadcast,
            })
        })
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            for (session, _) in &mut self.runs {
                session.close().await;
            }
        })
    }

    fn committed<'a>(
        &'a mut self,
        commits: &'a [mage_stream_ports::Commit],
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            for (session, _) in &mut self.runs {
                session.committed(commits).await?;
            }
            Ok(())
        })
    }

    fn transaction_committed(&mut self, commits: &[mage_stream_ports::Commit]) {
        for (session, _) in &mut self.runs {
            session.transaction_committed(commits);
        }
    }

    fn revoked(&mut self, partition: mage_stream_ports::PartitionId) {
        for (session, _) in &mut self.runs {
            session.revoked(partition);
        }
    }

    fn keeps_state(&self) -> bool {
        self.runs.iter().any(|(session, _)| session.keeps_state())
    }
}

/// The messages with a timer batch's envelope after them.
fn with_tick(
    messages: &RecordBatch,
    tick: &mage_stream_ports::Envelope,
) -> Result<RecordBatch, String> {
    let mut builder = mage_stream_ports::EnvelopeBuilder::new();
    for envelope in mage_stream_ports::read_envelope(messages).map_err(|e| e.to_string())? {
        builder.push(&envelope);
    }
    builder.push(tick);
    builder.finish().map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use mage_stream_ports::{Envelope, EnvelopeBuilder, RowError, read_envelope};

    /// Appends its name to each message's value and keeps the rest; `drop_all` keeps none.
    struct Tag {
        blocks: Vec<String>,
        drop_all: bool,
        reject_first: bool,
    }

    impl TransformSession for Tag {
        fn transform(
            &mut self,
            batch: RecordBatch,
        ) -> BoxFuture<'_, Result<TransformOutput, TransformError>> {
            Box::pin(async move {
                let mut builder = EnvelopeBuilder::new();
                if !self.drop_all {
                    for message in read_envelope(&batch).unwrap() {
                        let mut value = message.value.clone();
                        value.extend_from_slice(self.blocks.last().unwrap().as_bytes());
                        builder.push(&Envelope {
                            value,
                            ..Envelope::default()
                        });
                    }
                }
                let out = builder.finish().unwrap();
                Ok(TransformOutput {
                    outputs: self
                        .blocks
                        .iter()
                        .map(|b| (b.clone(), out.clone()))
                        .collect(),
                    row_errors: if self.reject_first {
                        vec![RowError {
                            row: 0,
                            error: "bad".into(),
                        }]
                    } else {
                        Vec::new()
                    },
                    blocks: Vec::new(),
                    broadcast: None,
                })
            })
        }

        fn close(&mut self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    fn batch(values: &[&str]) -> RecordBatch {
        let mut builder = EnvelopeBuilder::new();
        for value in values {
            builder.push(&Envelope {
                value: value.as_bytes().to_vec(),
                ..Envelope::default()
            });
        }
        builder.finish().unwrap()
    }

    fn values(batch: &RecordBatch) -> Vec<String> {
        read_envelope(batch)
            .unwrap()
            .into_iter()
            .map(|m| String::from_utf8(m.value).unwrap())
            .collect()
    }

    fn run(
        blocks: &[&str],
        drop_all: bool,
        reject_first: bool,
    ) -> (Box<dyn TransformSession>, String) {
        (
            Box::new(Tag {
                blocks: blocks
                    .iter()
                    .map(std::string::ToString::to_string)
                    .collect(),
                drop_all,
                reject_first,
            }),
            blocks.last().unwrap().to_string(),
        )
    }

    #[tokio::test]
    async fn each_run_takes_the_messages_of_the_one_before_and_sinks_get_theirs() {
        let mut chain = ChainedSession::new(
            vec![run(&["parse"], false, true), run(&["score"], false, true)],
            ["parse".to_string(), "score".to_string()].into(),
            None,
        );

        let output = chain.transform(batch(&["a", "b"])).await.unwrap();

        assert_eq!(values(&output.outputs["parse"]), ["aparse", "bparse"]);
        assert_eq!(
            values(&output.outputs["score"]),
            ["aparsescore", "bparsescore"]
        );
        // Only the first run's messages are the batch's own rows.
        assert_eq!(output.row_errors.len(), 1);
    }

    #[tokio::test]
    async fn a_run_that_keeps_nothing_ends_the_batch_there() {
        let mut chain = ChainedSession::new(
            vec![run(&["filter"], true, false), run(&["score"], false, false)],
            ["score".to_string()].into(),
            None,
        );

        let output = chain.transform(batch(&["a"])).await.unwrap();

        assert!(output.outputs.is_empty());
    }
}
