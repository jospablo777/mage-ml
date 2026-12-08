//! The PostgreSQL Singer source (ADR-0050): what `sources/postgresql` writes for `FULL_TABLE`
//! and INCREMENTAL streams, read with one `COPY (SELECT ...) TO STDOUT` per stream, and for
//! `LOG_BASED` streams, whose changes are read from the write-ahead log ([`crate::singer_log`]).
//!
//! The query and the lines come from [`mage_singer::source`]; each column's text is read as
//! psycopg2 casts its type ([`mage_singer::pgtext`]), with the session psycopg2 relies on:
//! ISO dates, `postgres` intervals, hex bytea. The session's time zone and float digits are
//! the server's, as they were for psycopg2.

use std::io::Write;

use futures_util::StreamExt;
use mage_singer::pgtext::{ColumnCaster, caster, decode};
use mage_singer::source::{
    Batch, Log, LogMode, RowLines, SourceSession, SqlDialect, StreamPlan, plan,
};
use mage_singer::{PyValue, RetryPolicy, SingerError};
use tokio::runtime::Handle;

use crate::singer::{connect, db_error};

pub use mage_singer::source::Counts;

fn invalid(context: &str, e: impl std::fmt::Display) -> SingerError {
    SingerError::Invalid(format!("{context}: {e}"))
}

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
    let schema = match request.config.get("schema") {
        Some(PyValue::Str(s)) => s.clone(),
        _ => {
            return Err(SingerError::Invalid(
                "The PostgreSQL source needs schema in its config.".into(),
            ));
        }
    };
    let plans = plan(
        request.catalog,
        request.state,
        request.query,
        request.selected_streams,
        &SqlDialect::Postgres { schema },
        Batch::from_query(request.query),
    )?;
    let mut session = Session {
        handle,
        config: request.config,
        client: None,
    };
    mage_singer::source::sync(
        &plans,
        &mut session,
        out,
        log,
        RetryPolicy::from_env(),
        &std::thread::sleep,
    )
}

struct Session<'a> {
    handle: &'a Handle,
    config: &'a PyValue,
    client: Option<tokio_postgres::Client>,
}

impl SourceSession for Session<'_> {
    /// A connection with the session psycopg2 relies on.
    fn open(&mut self) -> Result<(), SingerError> {
        self.client = None;
        let client = self.handle.block_on(async {
            let client = connect(self.config).await?;
            client
                .batch_execute(
                    "SET DateStyle = 'ISO, MDY'; SET IntervalStyle = 'postgres'; \
                     SET bytea_output = 'hex'",
                )
                .await
                .map_err(|e| db_error("setting the session", &e))?;
            Ok::<_, SingerError>(client)
        })?;
        self.client = Some(client);
        Ok(())
    }

    fn read(&mut self, stream: &StreamPlan, rows: &mut RowLines<'_>) -> Result<(), SingerError> {
        let client = self
            .client
            .as_ref()
            .ok_or_else(|| SingerError::Retryable("No connection.".into()))?;
        self.handle.block_on(read_rows(client, stream, rows))
    }

    fn log_position(&mut self, _: &StreamPlan) -> Result<u64, SingerError> {
        let client = self
            .client
            .as_ref()
            .ok_or_else(|| SingerError::Retryable("No connection.".into()))?;
        self.handle
            .block_on(crate::singer_log::log_position(client, self.config))
    }

    fn read_changes(
        &mut self,
        stream: &StreamPlan,
        after: u64,
        rows: &mut RowLines<'_>,
        log: Log<'_>,
    ) -> Result<(), SingerError> {
        let client = self
            .client
            .as_ref()
            .ok_or_else(|| SingerError::Retryable("No connection.".into()))?;
        self.handle.block_on(crate::singer_log::read_changes(
            client,
            self.config,
            stream,
            after,
            rows,
            log,
        ))
    }
}

/// Reads the batch's rows past those `rows` has written.
async fn read_rows(
    client: &tokio_postgres::Client,
    stream: &StreamPlan,
    rows: &mut RowLines<'_>,
) -> Result<(), SingerError> {
    let query = stream.batch_query_after(rows.read());
    // The columns' types, as psycopg2 saw them in the row description.
    let statement = client
        .prepare(&query)
        .await
        .map_err(|e| db_error("reading the query's columns", &e))?;
    let casters: Vec<ColumnCaster> = statement
        .columns()
        .iter()
        .map(|c| caster(c.type_().oid()))
        .collect();
    if casters.len() != stream.columns.len() {
        return Err(SingerError::Invalid(format!(
            "The query of {} gives {} columns for {} selected.",
            stream.tap_stream_id,
            casters.len(),
            stream.columns.len()
        )));
    }
    let copy = client
        .copy_out(&format!("COPY ({query}) TO STDOUT"))
        .await
        .map_err(|e| db_error("reading the rows", &e))?;
    futures_util::pin_mut!(copy);
    let mut pending: Vec<u8> = Vec::new();
    while let Some(chunk) = copy.next().await {
        let chunk = chunk.map_err(|e| db_error("reading the rows", &e))?;
        pending.extend_from_slice(&chunk);
        let mut start = 0;
        while let Some(end) = pending[start..].iter().position(|b| *b == b'\n') {
            rows.row_or_column(decode_row(&pending[start..start + end], &casters)?)?;
            start += end + 1;
        }
        pending.drain(..start);
    }
    if !pending.is_empty() {
        return Err(SingerError::Retryable(
            "The rows ended in the middle of one.".into(),
        ));
    }
    Ok(())
}

/// One COPY text row: tab-separated fields, `\N` for NULL, backslash escapes. A failure
/// names its column's index.
fn decode_row(
    row: &[u8],
    casters: &[ColumnCaster],
) -> Result<Result<Vec<PyValue>, (usize, SingerError)>, SingerError> {
    let mut values = Vec::with_capacity(casters.len());
    for (index, (field, caster)) in row.split(|b| *b == b'\t').zip(casters).enumerate() {
        if field == b"\\N" {
            values.push(PyValue::Null);
            continue;
        }
        let decoded = unescape(field).and_then(|text| decode(*caster, &text));
        match decoded {
            Ok(value) => values.push(value),
            Err(e) => return Ok(Err((index, e))),
        }
    }
    if values.len() != casters.len() {
        return Err(SingerError::Invalid(format!(
            "A row has {} fields for {} columns.",
            values.len(),
            casters.len()
        )));
    }
    Ok(Ok(values))
}

/// COPY text's escapes: `\b \f \n \r \t \v \\`, octal `\NNN`, hex `\xHH`.
fn unescape(field: &[u8]) -> Result<String, SingerError> {
    if !field.contains(&b'\\') {
        return String::from_utf8(field.to_vec()).map_err(|e| invalid("a value is not UTF-8", e));
    }
    let mut out = Vec::with_capacity(field.len());
    let mut i = 0;
    while i < field.len() {
        if field[i] != b'\\' || i + 1 == field.len() {
            out.push(field[i]);
            i += 1;
            continue;
        }
        let next = field[i + 1];
        i += 2;
        match next {
            b'b' => out.push(8),
            b'f' => out.push(12),
            b'n' => out.push(b'\n'),
            b'r' => out.push(b'\r'),
            b't' => out.push(b'\t'),
            b'v' => out.push(11),
            b'0'..=b'7' => {
                let mut value = u32::from(next - b'0');
                let mut digits = 1;
                while digits < 3 && i < field.len() && (b'0'..=b'7').contains(&field[i]) {
                    value = value * 8 + u32::from(field[i] - b'0');
                    i += 1;
                    digits += 1;
                }
                out.push(u8::try_from(value).unwrap_or(u8::MAX));
            }
            b'x' => {
                let mut value = 0u32;
                let mut digits = 0;
                while digits < 2 && i < field.len() && field[i].is_ascii_hexdigit() {
                    value = value * 16 + (field[i] as char).to_digit(16).unwrap_or(0);
                    i += 1;
                    digits += 1;
                }
                out.push(u8::try_from(value).unwrap_or(u8::MAX));
            }
            other => out.push(other),
        }
    }
    String::from_utf8(out).map_err(|e| invalid("a value is not UTF-8", e))
}

/// `--discover` and `--discover_streams`: the rows of the source's discovery query, for
/// the named tables or all of them ([`mage_singer::discovery`] builds the catalog).
pub fn discover_rows(
    handle: &Handle,
    config: &PyValue,
    streams: Option<&[String]>,
) -> Result<Vec<mage_singer::discovery::ColumnRow>, SingerError> {
    let schema = match config.get("schema") {
        Some(PyValue::Str(s)) => s.clone(),
        _ => {
            return Err(SingerError::Invalid(
                "The PostgreSQL source needs schema in its config.".into(),
            ));
        }
    };
    let query = mage_singer::discovery::postgres_query(&schema, streams);
    handle.block_on(async {
        let client = connect(config).await?;
        let messages = client
            .simple_query(&query)
            .await
            .map_err(|e| db_error("discovering the tables", &e))?;
        Ok(messages
            .into_iter()
            .filter_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(row) => {
                    let text = |i: usize| row.get(i).map(str::to_string);
                    Some(mage_singer::discovery::ColumnRow {
                        table: text(0).unwrap_or_default(),
                        default: text(1),
                        key: text(2),
                        name: text(3).unwrap_or_default(),
                        data_type: text(4).unwrap_or_default(),
                        nullable: text(5),
                    })
                }
                _ => None,
            })
            .collect())
    })
}

/// `--test_connection`: a connection opens with these settings.
pub fn test_connection(handle: &Handle, config: &PyValue) -> Result<(), SingerError> {
    handle.block_on(async { connect(config).await.map(drop) })
}

/// `--count_records`: each selected stream's rows, as its sync would read them (a
/// `LOG_BASED` stream counts 1, as in Python).
pub fn count_records(
    handle: &Handle,
    request: &SourceRequest<'_>,
) -> Result<Vec<(String, u64)>, SingerError> {
    let schema = match request.config.get("schema") {
        Some(PyValue::Str(s)) => s.clone(),
        _ => {
            return Err(SingerError::Invalid(
                "The PostgreSQL source needs schema in its config.".into(),
            ));
        }
    };
    let plans = plan(
        request.catalog,
        request.state,
        request.query,
        request.selected_streams,
        &SqlDialect::Postgres { schema },
        Batch::from_query(request.query),
    )?;
    handle.block_on(async {
        let client = connect(request.config).await?;
        let mut counts = Vec::new();
        for stream in &plans {
            // Python counts 1 for a read of the log; the initial read counts the table's.
            if matches!(stream.log, Some(LogMode::Changes { .. })) {
                counts.push((stream.tap_stream_id.clone(), 1));
                continue;
            }
            let row = client
                .query_one(&stream.count_query, &[])
                .await
                .map_err(|e| db_error("counting the rows", &e))?;
            let count: i64 = row.get(0);
            counts.push((stream.tap_stream_id.clone(), count.max(0).cast_unsigned()));
        }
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
    let schema = match config.get("schema") {
        Some(PyValue::Str(s)) => s.clone(),
        _ => {
            return Err(SingerError::Invalid(
                "The PostgreSQL source needs schema in its config.".into(),
            ));
        }
    };
    let plans = mage_singer::source::sample_plans(
        catalog,
        streams,
        &SqlDialect::Postgres { schema },
        mage_singer::source::fetch_limit(config),
    )?;
    let mut session = Session {
        handle,
        config,
        client: None,
    };
    mage_singer::source::sample(
        &plans,
        &mut session,
        log,
        RetryPolicy::from_env(),
        &std::thread::sleep,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copy_text_reads_back() {
        assert_eq!(unescape(br"a\tb\nc\\d\101\x42").unwrap(), "a\tb\nc\\dAB");
        assert_eq!(unescape(b"plain").unwrap(), "plain");
        let casters = [caster(23), caster(25)];
        assert_eq!(
            decode_row(b"1\t\\N", &casters).unwrap().unwrap(),
            vec![PyValue::Int("1".into()), PyValue::Null]
        );
        assert!(decode_row(b"1", &casters).is_err());
        assert_eq!(decode_row(b"x\tok", &casters).unwrap().unwrap_err().0, 0);
    }
}
