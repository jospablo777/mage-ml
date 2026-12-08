//! The initial copy of the tables, and the record of what was copied.

use super::{Client, ConnectorError, SimpleQueryMessage, classify, qualified, write_value};

/// Where a stream keeps that its initial copy is done, with the tables named then: the
/// service's state files.
pub trait CopyRecord: Send + Sync {
    /// None until the copy is done; then the tables named (none for every table of the
    /// publication, or a copy done before the tables were kept).
    fn done(&self, slot: &str) -> Result<Option<Vec<String>>, ConnectorError>;
    fn mark_done(&self, slot: &str, tables: &[String]) -> Result<(), ConnectorError>;
    /// Back to no copy done: the next start copies every table named.
    fn forget(&self, slot: &str) -> Result<(), ConnectorError>;
}

/// The initial copy under way: a task on a connection of its own reads the tables in one
/// snapshot and sends each row's message here. Receiving is safe to cancel (the stream
/// drops a pending read on its ticks), and the bound keeps the copy from reading ahead.
pub(crate) struct Copy {
    /// Each row's message with the index of its table.
    pub(crate) rows: tokio::sync::mpsc::Receiver<Result<(usize, Vec<u8>), ConnectorError>>,
    pub(crate) task: tokio::task::JoinHandle<()>,
}

impl Drop for Copy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Rows fetched from the copy's cursor at a time, and rows waiting in the channel.
pub(crate) const COPY_FETCH: usize = 5000;

/// Each table's rows as change messages (`_mage_operation: snapshot`, at the slot's
/// position `lsn`), in one read-only snapshot, values written as changes write them.
pub(crate) async fn copy_tables(
    client: &Client,
    tables: &[String],
    lsn: u64,
    send: &tokio::sync::mpsc::Sender<Result<(usize, Vec<u8>), ConnectorError>>,
) -> Result<(), ConnectorError> {
    client
        .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET LOCAL TIME ZONE 'UTC'")
        .await
        .map_err(|e| classify("starting the initial copy", &e))?;
    for (index, table) in tables.iter().enumerate() {
        let statement = client
            .prepare(&format!("SELECT * FROM {}", qualified(table)))
            .await
            .map_err(|e| classify(&format!("reading {table} to copy it"), &e))?;
        let columns: Vec<(Vec<u8>, u32)> = statement
            .columns()
            .iter()
            .map(|c| {
                let mut key = serde_json::to_vec(c.name()).unwrap_or_default();
                key.push(b':');
                (key, c.type_().oid())
            })
            .collect();
        let (namespace, name) = table.split_once('.').unwrap_or(("public", table));
        let mut suffix = b",\"_mage_operation\":\"snapshot\",\"_mage_schema\":".to_vec();
        suffix.extend(serde_json::to_vec(namespace).unwrap_or_default());
        suffix.extend_from_slice(b",\"_mage_table\":");
        suffix.extend(serde_json::to_vec(name).unwrap_or_default());
        suffix.extend_from_slice(format!(",\"_mage_lsn\":{lsn}}}").as_bytes());
        client
            .batch_execute(&format!(
                "DECLARE mage_copy NO SCROLL CURSOR FOR SELECT * FROM {}",
                qualified(table)
            ))
            .await
            .map_err(|e| classify(&format!("copying {table}"), &e))?;
        loop {
            let messages = client
                .simple_query(&format!("FETCH {COPY_FETCH} FROM mage_copy"))
                .await
                .map_err(|e| classify(&format!("copying {table}"), &e))?;
            let mut fetched = 0;
            for message in &messages {
                let SimpleQueryMessage::Row(row) = message else {
                    continue;
                };
                fetched += 1;
                let mut out = Vec::with_capacity(256);
                out.push(b'{');
                for (index, (key, type_oid)) in columns.iter().enumerate() {
                    if index > 0 {
                        out.push(b',');
                    }
                    out.extend_from_slice(key);
                    match row.get(index) {
                        None => out.extend_from_slice(b"null"),
                        Some(text) => write_value(&mut out, *type_oid, text.as_bytes()),
                    }
                }
                out.extend_from_slice(&suffix);
                if send.send(Ok((index, out))).await.is_err() {
                    // The stream stopped reading.
                    return Ok(());
                }
            }
            if fetched < COPY_FETCH {
                break;
            }
        }
        client
            .batch_execute("CLOSE mage_copy")
            .await
            .map_err(|e| classify("copying", &e))?;
    }
    client
        .batch_execute("COMMIT")
        .await
        .map_err(|e| classify("ending the initial copy", &e))
}
