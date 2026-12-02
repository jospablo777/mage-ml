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
use mage_singer::{PyValue, SingerError};
use tokio::runtime::Handle;

use crate::singer::connect;

/// Lines written per flush.
const FLUSH_BYTES: usize = 1 << 20;

fn invalid(context: &str, e: impl std::fmt::Display) -> SingerError {
    SingerError::Invalid(format!("{context}: {e}"))
}

fn db_error(context: &str, e: tokio_postgres::Error) -> SingerError {
    match e.as_db_error() {
        Some(db) => SingerError::Invalid(format!("{context}: {}", db.message())),
        None => invalid(context, e),
    }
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

/// Syncs the selected streams: their SCHEMA, RECORD and STATE lines into `out`.
pub fn sync(
    handle: &Handle,
    request: SourceRequest<'_>,
    out: &mut dyn Write,
    log: &mut dyn FnMut(&str, PyValue),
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
    handle.block_on(async {
        let client = connect(request.config).await?;
        client
            .batch_execute(
                "SET DateStyle = 'ISO, MDY'; SET IntervalStyle = 'postgres'; \
                 SET bytea_output = 'hex'",
            )
            .await
            .map_err(|e| db_error("setting the session", e))?;
        let mut counts = Vec::new();
        for stream in &plans {
            let count = sync_stream(&client, stream, out, log).await?;
            counts.push((stream.tap_stream_id.clone(), count));
        }
        Ok(counts)
    })
}

async fn sync_stream(
    client: &tokio_postgres::Client,
    stream: &StreamPlan,
    out: &mut dyn Write,
    log: &mut dyn FnMut(&str, PyValue),
) -> Result<u64, SingerError> {
    let write = |out: &mut dyn Write, text: &str| {
        out.write_all(text.as_bytes())
            .map_err(|e| invalid("writing the lines", e))
    };
    write(out, &format!("{}\n", stream.schema_line))?;
    let query = stream.batch_query();
    log(
        &format!("Load data for stream {} started.", stream.tap_stream_id),
        PyValue::Dict(vec![
            ("query".into(), PyValue::Str(query.clone())),
            ("stream".into(), PyValue::Str(stream.tap_stream_id.clone())),
        ]),
    );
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
    let mut count = 0u64;
    while let Some(chunk) = copy.next().await {
        let chunk = chunk.map_err(|e| db_error("reading the rows", e))?;
        pending.extend_from_slice(&chunk);
        let mut start = 0;
        while let Some(end) = pending[start..].iter().position(|b| *b == b'\n') {
            let row = &pending[start..start + end];
            stream.row_lines(decode_row(row, &casters)?, &mut lines);
            count += 1;
            start += end + 1;
            if lines.len() >= FLUSH_BYTES {
                write(out, &lines)?;
                lines.clear();
            }
        }
        pending.drain(..start);
    }
    if !pending.is_empty() {
        return Err(SingerError::Invalid(
            "The rows ended in the middle of one.".into(),
        ));
    }
    write(out, &lines)?;
    out.flush().map_err(|e| invalid("writing the lines", e))?;
    log(
        &format!("Load data for stream {} completed.", stream.tap_stream_id),
        PyValue::Dict(vec![
            ("records".into(), PyValue::Int(count.to_string())),
            ("stream".into(), PyValue::Str(stream.tap_stream_id.clone())),
        ]),
    );
    Ok(count)
}

/// One COPY text row: tab-separated fields, `\N` for NULL, backslash escapes.
fn decode_row(row: &[u8], casters: &[ColumnCaster]) -> Result<Vec<PyValue>, SingerError> {
    let mut values = Vec::with_capacity(casters.len());
    for (field, caster) in row.split(|b| *b == b'\t').zip(casters) {
        if field == b"\\N" {
            values.push(PyValue::Null);
            continue;
        }
        let text = unescape(field)?;
        values.push(decode(*caster, &text)?);
    }
    if values.len() != casters.len() {
        return Err(SingerError::Invalid(format!(
            "A row has {} fields for {} columns.",
            values.len(),
            casters.len()
        )));
    }
    Ok(values)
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
            decode_row(b"1\t\\N", &casters).unwrap(),
            vec![PyValue::Int("1".into()), PyValue::Null]
        );
        assert!(decode_row(b"1", &casters).is_err());
    }
}
