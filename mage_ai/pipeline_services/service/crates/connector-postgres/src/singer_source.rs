//! The PostgreSQL Singer source (ADR-0050): what `sources/postgresql` writes for FULL_TABLE
//! and INCREMENTAL streams, read with one `COPY (SELECT ...) TO STDOUT` per stream.
//!
//! The query and the lines come from [`mage_singer::source`]; each column's text is read as
//! psycopg2 casts its type ([`mage_singer::pgtext`]), with the session psycopg2 relies on:
//! ISO dates, `postgres` intervals, hex bytea. The session's time zone and float digits are
//! the server's, as they were for psycopg2.

use std::io::Write;

use futures_util::StreamExt;
use mage_singer::pgtext::{ColumnCaster, caster, decode};
use mage_singer::source::{Batch, StreamPlan, plan};
use mage_singer::{PyValue, RetryPolicy, SingerError};
use tokio::runtime::Handle;

use crate::singer::{connect, db_error};

/// Lines written per flush.
const FLUSH_BYTES: usize = 1 << 20;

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

/// How many rows each stream wrote.
pub type Counts = Vec<(String, u64)>;

/// A log line: its level, message and tags.
pub type Log<'a> = &'a mut dyn FnMut(&str, &str, PyValue);

/// Syncs the selected streams: their SCHEMA, RECORD and STATE lines into `out`. A lost
/// connection (or a server restarting) is retried after a pause that doubles; a read cut
/// short continues after its last written row when the rows' order is total.
pub fn sync(
    handle: &Handle,
    request: SourceRequest<'_>,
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
        &schema,
        Batch::from_query(request.query),
    )?;
    let policy = RetryPolicy::from_env();
    handle.block_on(async {
        let mut client = session(request.config, policy, log).await?;
        let mut counts = Vec::new();
        for stream in &plans {
            out.write_all(format!("{}\n", stream.schema_line).as_bytes())
                .map_err(|e| invalid("writing the lines", e))?;
            log(
                "INFO",
                &format!("Load data for stream {} started.", stream.tap_stream_id),
                PyValue::Dict(vec![
                    ("query".into(), PyValue::Str(stream.batch_query())),
                    ("stream".into(), PyValue::Str(stream.tap_stream_id.clone())),
                ]),
            );
            let started = std::time::Instant::now();
            let mut read = 0u64;
            let mut attempt = 0u32;
            loop {
                match read_rows(&client, stream, out, &mut read).await {
                    Ok(()) => break,
                    Err(error) if error.is_retryable() && attempt < policy.retries => {
                        if read > 0 && !stream.total_order {
                            return Err(SingerError::Invalid(format!(
                                "{error} (after {read} rows of {}, whose rows have no key to \
                                 continue from: run the batch again)",
                                stream.tap_stream_id
                            )));
                        }
                        attempt += 1;
                        let wait = policy.wait(attempt);
                        log(
                            "WARNING",
                            &format!(
                                "Reading stream {} failed after {read} rows and continues in \
                                 {:.1} s (retry {attempt} of {}): {error}",
                                stream.tap_stream_id,
                                wait.as_secs_f64(),
                                policy.retries
                            ),
                            PyValue::Dict(vec![
                                ("retry".into(), PyValue::Int(attempt.to_string())),
                                ("stream".into(), PyValue::Str(stream.tap_stream_id.clone())),
                            ]),
                        );
                        tokio::time::sleep(wait).await;
                        client = session(request.config, policy, log).await?;
                    }
                    Err(error) if error.is_retryable() && attempt > 0 => {
                        return Err(SingerError::Invalid(format!(
                            "{error} (still failing after {attempt} retries; MAGE_SINGER_RETRIES \
                             sets how many)"
                        )));
                    }
                    Err(error) => return Err(error),
                }
            }
            let seconds = started.elapsed().as_secs_f64();
            log(
                "INFO",
                &format!("Load data for stream {} completed.", stream.tap_stream_id),
                PyValue::Dict(vec![
                    ("records".into(), PyValue::Int(read.to_string())),
                    (
                        "rows_per_second".into(),
                        PyValue::Int(((read as f64) / seconds.max(1e-6)).round().to_string()),
                    ),
                    ("stream".into(), PyValue::Str(stream.tap_stream_id.clone())),
                ]),
            );
            counts.push((stream.tap_stream_id.clone(), read));
        }
        Ok(counts)
    })
}

/// A connection with the session psycopg2 relies on; connecting is retried as reading is.
async fn session(
    config: &PyValue,
    policy: RetryPolicy,
    log: Log<'_>,
) -> Result<tokio_postgres::Client, SingerError> {
    let mut attempt = 0u32;
    loop {
        let result = async {
            let client = connect(config).await?;
            client
                .batch_execute(
                    "SET DateStyle = 'ISO, MDY'; SET IntervalStyle = 'postgres'; \
                     SET bytea_output = 'hex'",
                )
                .await
                .map_err(|e| db_error("setting the session", e))?;
            Ok::<_, SingerError>(client)
        }
        .await;
        match result {
            Ok(client) => return Ok(client),
            Err(error) if error.is_retryable() && attempt < policy.retries => {
                attempt += 1;
                let wait = policy.wait(attempt);
                log(
                    "WARNING",
                    &format!(
                        "Connecting failed and is tried again in {:.1} s (retry {attempt} of \
                         {}): {error}",
                        wait.as_secs_f64(),
                        policy.retries
                    ),
                    PyValue::Dict(vec![("retry".into(), PyValue::Int(attempt.to_string()))]),
                );
                tokio::time::sleep(wait).await;
            }
            Err(error) => return Err(error),
        }
    }
}

/// Reads the batch's rows past the first `read`, writing their lines; `read` counts the rows
/// whose lines are written, so a retry continues after them.
async fn read_rows(
    client: &tokio_postgres::Client,
    stream: &StreamPlan,
    out: &mut dyn Write,
    read: &mut u64,
) -> Result<(), SingerError> {
    let write = |out: &mut dyn Write, text: &str| {
        out.write_all(text.as_bytes())
            .map_err(|e| invalid("writing the lines", e))
    };
    let query = stream.batch_query_after(*read);
    // The columns' types, as psycopg2 saw them in the row description.
    let statement = client
        .prepare(&query)
        .await
        .map_err(|e| db_error("reading the query's columns", e))?;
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
        .map_err(|e| db_error("reading the rows", e))?;
    futures_util::pin_mut!(copy);
    let mut pending: Vec<u8> = Vec::new();
    let mut lines = String::with_capacity(FLUSH_BYTES + 64 * 1024);
    let mut buffered = 0u64;
    while let Some(chunk) = copy.next().await {
        let chunk = chunk.map_err(|e| db_error("reading the rows", e))?;
        pending.extend_from_slice(&chunk);
        let mut start = 0;
        while let Some(end) = pending[start..].iter().position(|b| *b == b'\n') {
            let row = &pending[start..start + end];
            let values = decode_row(row, &casters).map_err(|e| {
                SingerError::Invalid(format!(
                    "Stream {}, row {}: {e}",
                    stream.tap_stream_id,
                    *read + buffered + 1
                ))
            })?;
            let values = name_columns(values, &stream.columns)?;
            stream.row_lines(values, &mut lines);
            buffered += 1;
            start += end + 1;
            if lines.len() >= FLUSH_BYTES {
                write(out, &lines)?;
                lines.clear();
                *read += buffered;
                buffered = 0;
            }
        }
        pending.drain(..start);
    }
    if !pending.is_empty() {
        return Err(SingerError::Retryable(
            "The rows ended in the middle of one.".into(),
        ));
    }
    write(out, &lines)?;
    out.flush().map_err(|e| invalid("writing the lines", e))?;
    *read += buffered;
    Ok(())
}

/// Decoded values, or the column a failure is in.
fn name_columns(
    values: Result<Vec<PyValue>, (usize, SingerError)>,
    columns: &[String],
) -> Result<Vec<PyValue>, SingerError> {
    values.map_err(|(index, e)| {
        let column = columns.get(index).map(String::as_str).unwrap_or("?");
        SingerError::Invalid(format!("column {column}: {e}"))
    })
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
                out.push(value as u8);
            }
            b'x' => {
                let mut value = 0u32;
                let mut digits = 0;
                while digits < 2 && i < field.len() && field[i].is_ascii_hexdigit() {
                    value = value * 16 + (field[i] as char).to_digit(16).unwrap_or(0);
                    i += 1;
                    digits += 1;
                }
                out.push(value as u8);
            }
            other => out.push(other),
        }
    }
    String::from_utf8(out).map_err(|e| invalid("a value is not UTF-8", e))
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
        let error = name_columns(
            decode_row(b"x\tok", &casters).unwrap(),
            &["id".to_string(), "name".to_string()],
        )
        .unwrap_err();
        assert!(error.to_string().contains("column id"), "{error}");
    }
}
