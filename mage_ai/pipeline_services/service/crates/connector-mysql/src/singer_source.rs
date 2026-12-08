//! The MySQL Singer source (ADR-0050): what `sources/mysql` writes for `FULL_TABLE` and
//! INCREMENTAL streams, read with one query per stream whose rows stream in as the server
//! sends them, where the Python source pages with `LIMIT` and `OFFSET` and a second's pause.
//!
//! The query and the lines come from [`mage_singer::source`]; each column's text is read as
//! mysql-connector converts its type ([`mage_singer::mysqltext`]), in the session the
//! Python connection sets: time zone `+00:00`, UTF-8 (utf8mb4).
//!
//! `LOG_BASED` streams read the table, then the binary log ([`crate::singer_log`]).
//!
//! `connection_method: ssh_tunnel` opens a tunnel through the bastion ([`mage_ssh_tunnel`]);
//! `conn_kwargs` takes mysql-connector's TLS, timeout and time zone arguments
//! ([`crate::singer`]).

use std::io::Write;

use mage_singer::mysqltext::{Caster, caster, decode};
use mage_singer::source::{
    Batch, Log, LogMode, RowLines, SourceSession, SqlDialect, StreamPlan, plan,
};
use mage_singer::{PyValue, RetryPolicy, SingerError};
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Value};
use tokio::runtime::Handle;

use crate::Settings;
use crate::singer::{close, error, open, settings};

pub use mage_singer::source::Counts;

/// What a sync reads.
pub struct SourceRequest<'a> {
    pub config: &'a PyValue,
    pub catalog: &'a PyValue,
    pub state: Option<&'a PyValue>,
    pub query: &'a PyValue,
    pub selected_streams: Option<&'a [String]>,
}

/// Syncs the selected streams: their SCHEMA, RECORD and STATE lines into `out`, through
/// [`mage_singer::source::sync`] (retries, and reads that continue after their last row).
pub fn sync(
    handle: &Handle,
    request: &SourceRequest<'_>,
    out: &mut dyn Write,
    log: Log<'_>,
) -> Result<Counts, SingerError> {
    let settings = settings(request.config)?;
    let plans = plan(
        request.catalog,
        request.state,
        request.query,
        request.selected_streams,
        &SqlDialect::MySql,
        Batch::from_query(request.query),
    )?;
    let mut session = Session {
        handle,
        settings,
        conn: None,
        log_starts: std::collections::HashMap::default(),
    };
    let counts = mage_singer::source::sync(
        &plans,
        &mut session,
        out,
        log,
        RetryPolicy::from_env(),
        &std::thread::sleep,
    );
    session.close();
    counts
}

struct Session<'a> {
    handle: &'a Handle,
    settings: Settings,
    conn: Option<Conn>,
    /// `LOG_BASED` streams read whole: where the binary log ended before the table's read,
    /// which the next sync reads the log from.
    log_starts: std::collections::HashMap<String, u64>,
}

impl Session<'_> {
    fn close(&mut self) {
        close(self.handle, self.conn.take());
    }
}

impl SourceSession for Session<'_> {
    fn open(&mut self) -> Result<(), SingerError> {
        self.close();
        self.conn = Some(self.handle.block_on(open(&self.settings))?);
        Ok(())
    }

    fn read(&mut self, stream: &StreamPlan, rows: &mut RowLines<'_>) -> Result<(), SingerError> {
        let conn = self
            .conn
            .as_mut()
            .ok_or_else(|| SingerError::Retryable("No connection.".into()))?;
        if stream.log == Some(LogMode::Initial)
            && !self.log_starts.contains_key(&stream.tap_stream_id)
        {
            // Before the table's rows: a change made while they are read comes again from
            // the log, which the destination's upserts on the key make harmless.
            let start = self.handle.block_on(async {
                crate::singer_log::check(conn, &stream.tap_stream_id).await?;
                crate::singer_log::log_end(conn).await
            })?;
            self.log_starts.insert(stream.tap_stream_id.clone(), start);
        }
        self.handle.block_on(read_rows(conn, stream, rows))
    }

    fn log_position(&mut self, stream: &StreamPlan) -> Result<u64, SingerError> {
        self.log_starts
            .get(&stream.tap_stream_id)
            .copied()
            .ok_or_else(|| {
                SingerError::Invalid(format!(
                    "Stream {}: no binary log position was read before its table.",
                    stream.tap_stream_id
                ))
            })
    }

    fn read_changes(
        &mut self,
        stream: &StreamPlan,
        after: u64,
        rows: &mut RowLines<'_>,
        log: Log<'_>,
    ) -> Result<(), SingerError> {
        let conn = self
            .conn
            .as_mut()
            .ok_or_else(|| SingerError::Retryable("No connection.".into()))?;
        self.handle.block_on(crate::singer_log::read_changes(
            conn,
            &self.settings,
            stream,
            after,
            rows,
            log,
        ))
    }
}

/// Reads the batch's rows past those `rows` has written.
async fn read_rows(
    conn: &mut Conn,
    stream: &StreamPlan,
    rows: &mut RowLines<'_>,
) -> Result<(), SingerError> {
    let query = stream.batch_query_after(rows.read());
    let mut result = conn
        .query_iter(query)
        .await
        .map_err(|e| error("reading the rows", &e))?;
    // The columns' types, as mysql-connector saw them in the result's description.
    let casters: Vec<Caster> = result
        .columns_ref()
        .iter()
        .map(|c| caster(c.column_type() as u8, c.flags().bits(), c.character_set()))
        .collect();
    if casters.len() != stream.columns.len() {
        return Err(SingerError::Invalid(format!(
            "The query of {} gives {} columns for {} selected.",
            stream.tap_stream_id,
            casters.len(),
            stream.columns.len()
        )));
    }
    while let Some(row) = result
        .next()
        .await
        .map_err(|e| error("reading the rows", &e))?
    {
        rows.row_or_column(decode_row(row.unwrap_raw(), &casters))?;
    }
    Ok(())
}

/// A text-protocol row's values, or the index of the column a value failed in.
fn decode_row(
    values: Vec<Option<Value>>,
    casters: &[Caster],
) -> Result<Vec<PyValue>, (usize, SingerError)> {
    values
        .into_iter()
        .zip(casters)
        .enumerate()
        .map(|(index, (value, caster))| match value {
            None | Some(Value::NULL) => Ok(PyValue::Null),
            Some(Value::Bytes(bytes)) => decode(*caster, &bytes).map_err(|e| (index, e)),
            Some(other) => Err((
                index,
                SingerError::Invalid(format!("a binary-protocol value {other:?}")),
            )),
        })
        .collect()
}

/// `--discover` and `--discover_streams`: the rows of the source's discovery query, for
/// the named tables or all of them ([`mage_singer::discovery`] builds the catalog).
pub fn discover_rows(
    handle: &Handle,
    config: &PyValue,
    streams: Option<&[String]>,
) -> Result<Vec<mage_singer::discovery::ColumnRow>, SingerError> {
    let settings = settings(config)?;
    let query = mage_singer::discovery::mysql_query(&settings.database, streams);
    handle.block_on(async {
        let mut conn = open(&settings).await?;
        let rows: Vec<mysql_async::Row> = conn
            .query(query)
            .await
            .map_err(|e| error("discovering the tables", &e))?;
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), conn.disconnect()).await;
        Ok(rows
            .into_iter()
            .map(|mut row| {
                let mut text = |i: usize| -> Option<String> {
                    match row.take::<Value, usize>(i) {
                        Some(Value::NULL) | None => None,
                        Some(Value::Bytes(b)) => Some(String::from_utf8_lossy(&b).into_owned()),
                        Some(other) => Some(other.as_sql(true).trim_matches('\'').to_string()),
                    }
                };
                mage_singer::discovery::ColumnRow {
                    table: text(0).unwrap_or_default(),
                    default: text(1),
                    key: text(2),
                    name: text(3).unwrap_or_default(),
                    data_type: text(4).unwrap_or_default(),
                    nullable: text(5),
                }
            })
            .collect())
    })
}

/// `--test_connection`: a connection opens with these settings.
pub fn test_connection(handle: &Handle, config: &PyValue) -> Result<(), SingerError> {
    let settings = settings(config)?;
    handle.block_on(async {
        let conn = open(&settings).await?;
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), conn.disconnect()).await;
        Ok(())
    })
}

/// `--count_records`: each selected stream's rows, as its sync would read them (a
/// `LOG_BASED` stream counts 1, as in Python).
pub fn count_records(
    handle: &Handle,
    request: &SourceRequest<'_>,
) -> Result<Vec<(String, u64)>, SingerError> {
    let settings = settings(request.config)?;
    let plans = plan(
        request.catalog,
        request.state,
        request.query,
        request.selected_streams,
        &SqlDialect::MySql,
        Batch::from_query(request.query),
    )?;
    handle.block_on(async {
        let mut conn = open(&settings).await?;
        let mut counts = Vec::new();
        for stream in &plans {
            if stream.replication_method == "LOG_BASED" {
                counts.push((stream.tap_stream_id.clone(), 1));
                continue;
            }
            let count: Option<u64> = conn
                .query_first(&stream.count_query)
                .await
                .map_err(|e| error("counting the rows", &e))?;
            counts.push((stream.tap_stream_id.clone(), count.unwrap_or(0)));
        }
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), conn.disconnect()).await;
        Ok(counts)
    })
}

/// `--load_sample_data`: the first page of each named stream's rows, as records.
pub fn sample(
    handle: &Handle,
    config: &PyValue,
    catalog: &PyValue,
    streams: &[String],
    log: Log<'_>,
) -> Result<Vec<(String, Vec<PyValue>)>, SingerError> {
    let settings = settings(config)?;
    let plans = mage_singer::source::sample_plans(
        catalog,
        streams,
        &SqlDialect::MySql,
        mage_singer::source::fetch_limit(config),
    )?;
    let mut session = Session {
        handle,
        settings,
        conn: None,
        log_starts: std::collections::HashMap::default(),
    };
    let samples = mage_singer::source::sample(
        &plans,
        &mut session,
        log,
        RetryPolicy::from_env(),
        &std::thread::sleep,
    );
    close(handle, session.conn.take());
    samples
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_decode_or_name_their_column() {
        let casters = [Caster::Integer, Caster::Text];
        assert_eq!(
            decode_row(vec![Some(Value::Bytes(b"7".to_vec())), None], &casters).unwrap(),
            vec![PyValue::Int("7".into()), PyValue::Null]
        );
        assert_eq!(
            decode_row(
                vec![Some(Value::Bytes(b"x".to_vec())), Some(Value::NULL)],
                &casters
            )
            .unwrap_err()
            .0,
            0
        );
    }
}
