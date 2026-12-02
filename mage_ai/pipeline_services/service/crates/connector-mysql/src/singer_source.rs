//! The MySQL Singer source (ADR-0050): what `sources/mysql` writes for FULL_TABLE and
//! INCREMENTAL streams, read with one query per stream whose rows stream in as the server
//! sends them, where the Python source pages with `LIMIT` and `OFFSET` and a second's pause.
//!
//! The query and the lines come from [`mage_singer::source`]; each column's text is read as
//! mysql-connector converts its type ([`mage_singer::mysqltext`]), in the session the
//! Python connection sets: time zone `+00:00`, UTF-8 (utf8mb4).
//!
//! The Python source's SSH tunnel (`connection_method: ssh_tunnel`) and `conn_kwargs` are
//! its own: a config with either runs on the Python program.

use std::io::Write;
use std::time::Duration;

use mage_singer::mysqltext::{Caster, caster, decode};
use mage_singer::source::{Batch, Log, RowLines, SourceSession, SqlDialect, StreamPlan, plan};
use mage_singer::{PyValue, RetryPolicy, SingerError};
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Value};
use tokio::runtime::Handle;

use crate::{Settings, classify, connect};

pub use mage_singer::source::Counts;

/// What a sync reads.
pub struct SourceRequest<'a> {
    pub config: &'a PyValue,
    pub catalog: &'a PyValue,
    pub state: Option<&'a PyValue>,
    pub query: &'a PyValue,
    pub selected_streams: Option<&'a [String]>,
}

/// Why a config runs on the Python program, if it does.
pub fn needs_python(config: &PyValue) -> Option<&'static str> {
    if config.get("connection_method").and_then(PyValue::as_str) == Some("ssh_tunnel") {
        return Some("connection_method ssh_tunnel is the Python source's");
    }
    if config.get("conn_kwargs").is_some_and(PyValue::truthy) {
        return Some("conn_kwargs are mysql-connector's arguments, which the Python source takes");
    }
    None
}

fn error(doing: &str, e: mysql_async::Error) -> SingerError {
    let error = classify(doing, e);
    if error.retryable {
        SingerError::Retryable(error.message)
    } else {
        SingerError::Invalid(error.message)
    }
}

/// Syncs the selected streams: their SCHEMA, RECORD and STATE lines into `out`, through
/// [`mage_singer::source::sync`] (retries, and reads that continue after their last row).
pub fn sync(
    handle: &Handle,
    request: SourceRequest<'_>,
    out: &mut dyn Write,
    log: Log<'_>,
) -> Result<Counts, SingerError> {
    if let Some(reason) = needs_python(request.config) {
        return Err(SingerError::Invalid(format!(
            "{reason}: run it with MAGE_SINGER_RUNTIME=python."
        )));
    }
    let config: serde_json::Value = serde_json::from_str(&request.config.dumps())
        .map_err(|e| SingerError::Invalid(format!("The config: {e}")))?;
    let settings = Settings::new(&config).map_err(|e| SingerError::Invalid(e.message))?;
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
}

impl Session<'_> {
    /// Ends the connection on the runtime (a connection dropped outside one is not told).
    fn close(&mut self) {
        if let Some(conn) = self.conn.take() {
            self.handle.block_on(async {
                let _ = tokio::time::timeout(Duration::from_secs(2), conn.disconnect()).await;
            });
        }
    }
}

impl SourceSession for Session<'_> {
    fn open(&mut self) -> Result<(), SingerError> {
        self.close();
        let conn = self.handle.block_on(connect(&self.settings)).map_err(|e| {
            if e.retryable {
                SingerError::Retryable(e.message)
            } else {
                SingerError::Invalid(e.message)
            }
        })?;
        self.conn = Some(conn);
        Ok(())
    }

    fn read(&mut self, stream: &StreamPlan, rows: &mut RowLines<'_>) -> Result<(), SingerError> {
        let conn = self
            .conn
            .as_mut()
            .ok_or_else(|| SingerError::Retryable("No connection.".into()))?;
        self.handle.block_on(read_rows(conn, stream, rows))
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
        .map_err(|e| error("reading the rows", e))?;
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
        .map_err(|e| error("reading the rows", e))?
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configs_the_python_source_keeps() {
        let config = |text: &str| PyValue::parse(text).unwrap();
        assert!(needs_python(&config(r#"{"connection_method": "ssh_tunnel"}"#)).is_some());
        assert!(needs_python(&config(r#"{"conn_kwargs": {"ssl_ca": "x"}}"#)).is_some());
        assert!(
            needs_python(&config(
                r#"{"conn_kwargs": {}, "connection_method": "direct"}"#
            ))
            .is_none()
        );
    }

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
