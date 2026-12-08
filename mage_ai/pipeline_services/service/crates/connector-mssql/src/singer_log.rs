//! `LOG_BASED` SQL Server streams (`SINGER_GAPS` C2; MageML's Python source read `FULL_TABLE` and
//! INCREMENTAL only): the table's changes read from its change data capture (CDC) table.
//!
//! The first sync reads where CDC's log ends (`sys.fn_cdc_get_max_lsn`), then the table,
//! then bookmarks that position (`lsn`, its text as `CONVERT(..., 1)` writes it,
//! `0x0000002600000340002`). Each later sync reads the table's capture instance
//! (`cdc.fn_cdc_get_all_changes_<instance>`) after the bookmark up to where the log ended
//! when the sync began, in commit order: an insert or an update is the new row, a delete
//! the deleted row with `_mage_deleted_at`; an update of the key comes as a delete of the
//! old key and an insert. Changes made while the table was first read come again; the
//! stream's SCHEMA sets the key as its unique constraint (unless the catalog names one) with
//! UPDATE, so the destination upserts them.
//!
//! A position is ten bytes, past any integer column, so records carry no position and the
//! bookmark is text. Refused by name: a table without CDC, a selected column the capture
//! instance does not capture, and a bookmark older than what CDC keeps
//! (`fn_cdc_get_min_lsn`: its cleanup job keeps three days by default).
//!
//! CDC's capture job (SQL Server Agent) writes the change tables: without it running,
//! there are no changes to read, which the log says.

use std::io::Write;

use futures_util::TryStreamExt;
use mage_singer::destination::utc_now_text;
use mage_singer::source::{DELETED_COLUMN, Log, StreamPlan};
use mage_singer::{PyValue, SingerError};

use crate::{Connection, error};

/// Bookmark keys.
const COMPLETE: &str = "initial_full_table_complete";
const LSN: &str = "lsn";
const INSTANCE: &str = "capture_instance";
/// A STATE line after this many changes (at a transaction's end).
const STATE_EVERY: u64 = 1000;

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

fn str_(text: &str) -> PyValue {
    PyValue::Str(text.into())
}

/// A SQL Server string literal.
fn literal(text: &str) -> String {
    format!("N'{}'", text.replace('\'', "''"))
}

/// A SQL Server name in brackets.
fn bracketed(name: &str) -> String {
    format!("[{}]", name.replace(']', "]]"))
}

/// A position's text (`0x` and twenty hex digits), checked: it goes into a query.
fn position(text: &str) -> Result<String, SingerError> {
    let hex = text.strip_prefix("0x").or_else(|| text.strip_prefix("0X"));
    match hex {
        Some(digits) if digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_hexdigit()) => {
            Ok(format!("0x{}", digits.to_ascii_uppercase()))
        }
        _ => Err(invalid(format!(
            "The bookmark's lsn {text:?} is not a SQL Server log position (0x and 20 hex \
             digits)."
        ))),
    }
}

/// The position right after one, as `sys.fn_cdc_increment_lsn` gives it: the ten bytes as
/// a number, plus one (that function needs CLR, which Azure SQL Edge has not).
fn increment(position: &str) -> Result<String, SingerError> {
    let digits = position.trim_start_matches("0x");
    let value = u128::from_str_radix(digits, 16)
        .map_err(|_| invalid(format!("A log position {position}?")))?;
    let next = value
        .checked_add(1)
        .filter(|n| *n < 1 << 80)
        .ok_or_else(|| invalid(format!("The log position {position} is the last one.")))?;
    Ok(format!("0x{next:020X}"))
}

fn bookmark_of(state: Option<&PyValue>, id: &str) -> PyValue {
    state
        .and_then(|s| s.get("bookmarks"))
        .and_then(|b| b.get(id))
        .filter(|b| matches!(b, PyValue::Dict(_)))
        .cloned()
        .unwrap_or(PyValue::Dict(Vec::new()))
}

fn state_line(id: &str, bookmark: &PyValue) -> String {
    let message = PyValue::Dict(vec![
        ("type".into(), str_("STATE")),
        (
            "value".into(),
            PyValue::Dict(vec![(
                "bookmarks".into(),
                PyValue::Dict(vec![(id.to_string(), bookmark.clone())]),
            )]),
        ),
    ]);
    format!("{}\n", message.simplejson())
}

fn write(out: &mut dyn Write, text: &str) -> Result<(), SingerError> {
    out.write_all(text.as_bytes())
        .and_then(|()| out.flush())
        .map_err(|e| invalid(format!("writing the lines: {e}")))
}

/// Whether a stream reads its changes (else the table first): its first read done.
pub(crate) fn reads_changes(state: Option<&PyValue>, id: &str) -> bool {
    bookmark_of(state, id).get(COMPLETE) == Some(&PyValue::Bool(true))
}

/// The SCHEMA line of a `LOG_BASED` stream: the plan's, with `_mage_deleted_at`, `LOG_BASED`,
/// and the key as its unique constraint unless the catalog names one.
pub(crate) fn schema_line(plan: &StreamPlan) -> Result<String, SingerError> {
    let mut line = PyValue::parse(&plan.schema_line)?;
    if let Some(mut schema) = line.get("schema").cloned() {
        let mut properties = schema
            .get("properties")
            .and_then(PyValue::as_dict)
            .map(<[_]>::to_vec)
            .unwrap_or_default();
        properties.retain(|(name, _)| name != DELETED_COLUMN);
        properties.push((
            DELETED_COLUMN.into(),
            PyValue::parse(r#"{"format": "date-time", "type": ["null", "string"]}"#)?,
        ));
        schema.set("properties", PyValue::Dict(properties));
        line.set("schema", schema);
    }
    line.set("replication_method", str_("LOG_BASED"));
    if !line.get("unique_constraints").is_some_and(PyValue::truthy)
        && let Some(keys) = line.get("key_properties").filter(|k| k.truthy()).cloned()
    {
        line.set("unique_constraints", keys);
        line.set("unique_conflict_method", str_("UPDATE"));
    }
    Ok(line.simplejson())
}

/// One text or binary value of a query's single row.
async fn one_text(conn: &mut Connection, query: String) -> Result<Option<String>, SingerError> {
    let row = conn
        .simple_query(query)
        .await
        .map_err(|e| error("reading change data capture", &e))?
        .into_row()
        .await
        .map_err(|e| error("reading change data capture", &e))?;
    Ok(row.and_then(|r| {
        r.try_get::<&str, usize>(0)
            .ok()
            .flatten()
            .map(str::to_string)
    }))
}

/// The table's capture instance (the newest, when a table has two while its columns
/// change) and the columns it captures.
async fn capture_instance(
    conn: &mut Connection,
    schema: &str,
    table: &str,
    id: &str,
) -> Result<(String, Vec<String>), SingerError> {
    let object = literal(&format!("{}.{}", bracketed(schema), bracketed(table)));
    // Whether the table is there: a renamed or dropped table has no capture instance
    // either, and was told to turn change data capture on.
    let exists = conn
        .simple_query(format!(
            "SELECT CASE WHEN OBJECT_ID({object}) IS NULL THEN 0 ELSE 1 END"
        ))
        .await
        .map_err(|e| error("looking up the stream's table", &e))?
        .into_row()
        .await
        .map_err(|e| error("looking up the stream's table", &e))?
        .and_then(|r| r.try_get::<i32, usize>(0).ok().flatten())
        == Some(1);
    if !exists {
        return Err(invalid(format!(
            "Stream {id}: table {schema}.{table} is not in the database: it was renamed or \
             dropped. Take the stream out of the catalog, or discover the source again and \
             select the table by its new name (a new stream, copied in full)."
        )));
    }
    let query = format!(
        "SELECT TOP 1 ct.capture_instance FROM cdc.change_tables AS ct \
         WHERE ct.source_object_id = OBJECT_ID({object}) ORDER BY ct.create_date DESC"
    );
    let found = match conn.simple_query(query).await {
        Ok(stream) => stream
            .into_row()
            .await
            .map_err(|e| error("reading change data capture", &e))?
            .and_then(|r| {
                r.try_get::<&str, usize>(0)
                    .ok()
                    .flatten()
                    .map(str::to_string)
            }),
        // No cdc schema: CDC is off for the database.
        Err(tiberius::error::Error::Server(token)) if token.code() == 208 => None,
        Err(e) => return Err(error("reading change data capture", &e)),
    };
    let Some(instance) = found else {
        return Err(invalid(format!(
            "Stream {id}: LOG_BASED reads the table's change data capture, which is off. Turn \
             it on: EXEC sys.sp_cdc_enable_db; then EXEC sys.sp_cdc_enable_table \
             @source_schema = N'{schema}', @source_name = N'{table}', @role_name = NULL; \
             SQL Server Agent runs its capture job."
        )));
    };
    let query = format!(
        "SELECT cc.column_name FROM cdc.captured_columns AS cc \
         JOIN cdc.change_tables AS ct ON cc.object_id = ct.object_id \
         WHERE ct.capture_instance = {}",
        literal(&instance)
    );
    let rows = conn
        .simple_query(query)
        .await
        .map_err(|e| error("reading change data capture", &e))?
        .into_first_result()
        .await
        .map_err(|e| error("reading change data capture", &e))?;
    let columns = rows
        .iter()
        .filter_map(|r| {
            r.try_get::<&str, usize>(0)
                .ok()
                .flatten()
                .map(str::to_string)
        })
        .collect();
    Ok((instance, columns))
}

/// Where CDC's change tables end now, if the capture job wrote any.
async fn max_position(conn: &mut Connection) -> Result<Option<String>, SingerError> {
    one_text(
        conn,
        "SELECT CONVERT(varchar(22), sys.fn_cdc_get_max_lsn(), 1)".into(),
    )
    .await
}

/// Before a `LOG_BASED` stream's table is read: CDC is on for it, and where its log ends.
pub(crate) async fn before_table(
    conn: &mut Connection,
    schema: &str,
    plan: &StreamPlan,
) -> Result<(String, Option<String>), SingerError> {
    let id = plan.tap_stream_id.as_str();
    let (instance, captured) = capture_instance(conn, schema, id, id).await?;
    check_captured(plan, &captured, &instance)?;
    Ok((instance, max_position(conn).await?))
}

/// After the table: the bookmark that sends the next sync to the change table.
pub(crate) fn after_table(
    id: &str,
    instance: &str,
    position: Option<&str>,
    out: &mut dyn Write,
) -> Result<(), SingerError> {
    let bookmark = PyValue::Dict(vec![
        (COMPLETE.into(), PyValue::Bool(true)),
        (INSTANCE.into(), str_(instance)),
        (LSN.into(), position.map_or(PyValue::Null, str_)),
    ]);
    write(out, &state_line(id, &bookmark))
}

fn check_captured(
    plan: &StreamPlan,
    captured: &[String],
    instance: &str,
) -> Result<(), SingerError> {
    if let Some(missing) = plan.columns.iter().find(|c| !captured.contains(c)) {
        return Err(invalid(format!(
            "Stream {}: column {missing} is not captured by the capture instance {instance}. \
             Leave it out of the stream, or capture it (a new capture instance with \
             @captured_column_list).",
            plan.tap_stream_id
        )));
    }
    Ok(())
}

/// Writes the changes of a `LOG_BASED` stream after its bookmark; the changes written.
pub(crate) async fn changes(
    conn: &mut Connection,
    schema: &str,
    plan: &StreamPlan,
    state: Option<&PyValue>,
    // The table's money columns and its sql_variant columns.
    (money, variants): (&[String], &[String]),
    out: &mut dyn Write,
    log: Log<'_>,
) -> Result<u64, SingerError> {
    let id = plan.tap_stream_id.as_str();
    let (instance, captured) = capture_instance(conn, schema, id, id).await?;
    check_captured(plan, &captured, &instance)?;
    write(out, &format!("{}\n", schema_line(plan)?))?;
    let mut bookmark = bookmark_of(state, id);
    let after = match bookmark.get(LSN).and_then(PyValue::as_str) {
        Some(text) => Some(position(text)?),
        None => None,
    };
    let end = max_position(conn).await?;
    let minimum = one_text(
        conn,
        format!(
            "SELECT CONVERT(varchar(22), sys.fn_cdc_get_min_lsn({}), 1)",
            literal(&instance)
        ),
    )
    .await?
    .filter(|m| m != "0x00000000000000000000");
    let Some(end) = end else {
        log(
            "WARNING",
            &format!(
                "Stream {id}: change data capture has written no changes yet: is SQL Server \
                 Agent running its capture job?"
            ),
            PyValue::Dict(vec![("stream".into(), str_(id))]),
        );
        write(out, &state_line(id, &bookmark))?;
        return Ok(0);
    };
    // CDC keeps from its low mark: a bookmark before it lost the changes between them,
    // unless the low mark is the position right after the bookmark.
    if let (Some(after), Some(minimum)) = (&after, &minimum)
        && increment(after)?.as_str() < minimum.as_str()
    {
        return Err(invalid(format!(
            "Stream {id}: change data capture no longer has the changes after the bookmark \
             {after} (it keeps from {minimum}; its cleanup job keeps three days by default). \
             Delete the stream's state to read the table again."
        )));
    }
    let from = match &after {
        Some(after) => {
            if after.as_str() >= end.as_str() {
                write(out, &state_line(id, &bookmark))?;
                return Ok(0);
            }
            increment(after)?
        }
        None => match &minimum {
            Some(minimum) => minimum.clone(),
            None => format!("sys.fn_cdc_get_min_lsn({})", literal(&instance)),
        },
    };
    log(
        "INFO",
        &format!("Reading the changes of {id} from change data capture ({instance}) up to {end}."),
        PyValue::Dict(vec![("stream".into(), str_(id))]),
    );
    let selected: Vec<String> = plan
        .columns
        .iter()
        .map(|c| {
            if money.contains(c) {
                format!(
                    "CAST({} AS DECIMAL(19, 4)) AS {}",
                    bracketed(c),
                    bracketed(c)
                )
            } else if variants.contains(c) {
                crate::singer_source::variant_select(&bracketed(c))
            } else {
                bracketed(c)
            }
        })
        .collect();
    let query = format!(
        "SELECT CONVERT(varchar(22), [__$start_lsn], 1), [__$operation], {} \
         FROM cdc.{}({from}, {end}, N'all') ORDER BY [__$start_lsn], [__$seqval]",
        selected.join(", "),
        bracketed(&format!("fn_cdc_get_all_changes_{instance}"))
    );
    let mut rows = conn
        .simple_query(query)
        .await
        .map_err(|e| error(&format!("reading the changes of {id}"), &e))?
        .into_row_stream();
    let mut written = 0u64;
    let mut since_state = 0u64;
    let mut current: Option<String> = None;
    while let Some(row) = rows
        .try_next()
        .await
        .map_err(|e| error(&format!("reading the changes of {id}"), &e))?
    {
        let mut cells = row.cells();
        let lsn = cells
            .next()
            .and_then(|(_, data)| match data {
                tiberius::ColumnData::String(Some(text)) => Some(text.to_string()),
                _ => None,
            })
            .ok_or_else(|| invalid(format!("Stream {id}: a change without its position.")))?;
        let operation = cells.next().and_then(|(_, data)| match data {
            tiberius::ColumnData::I32(Some(n)) => Some(*n),
            _ => None,
        });
        // A transaction's changes share a position: a STATE between transactions only.
        if current.as_deref() != Some(lsn.as_str()) {
            if let Some(done) = current.take()
                && since_state >= STATE_EVERY
            {
                bookmark.set(LSN, PyValue::Str(done));
                write(out, &state_line(id, &bookmark))?;
                since_state = 0;
            }
            current = Some(lsn);
        }
        let cells: Vec<_> = cells.collect();
        let values = crate::singer_source::decode_row(&cells, &plan.columns, variants)
            .map_err(|(_, e)| invalid(format!("Stream {id}: {e}")))?;
        let mut record = Vec::with_capacity(plan.columns.len() + 1);
        for (name, value) in plan.columns.iter().zip(values) {
            record.push((name.clone(), value));
        }
        record.push((
            DELETED_COLUMN.into(),
            if operation == Some(1) {
                PyValue::Str(utc_now_text())
            } else {
                PyValue::Null
            },
        ));
        let message = PyValue::Dict(vec![
            ("type".into(), str_("RECORD")),
            ("stream".into(), str_(id)),
            ("record".into(), PyValue::Dict(record)),
        ]);
        write(out, &format!("{}\n", message.simplejson()))?;
        written += 1;
        since_state += 1;
    }
    bookmark.set(LSN, PyValue::Str(end));
    bookmark.set(INSTANCE, str_(&instance));
    write(out, &state_line(id, &bookmark))?;
    Ok(written)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_next_position_carries_into_the_higher_bytes() {
        assert_eq!(
            increment("0x0000002600000340002A").unwrap(),
            "0x0000002600000340002B"
        );
        assert_eq!(
            increment("0x000000260000034000FF").unwrap(),
            "0x00000026000003400100"
        );
        assert!(increment("0xFFFFFFFFFFFFFFFFFFFF").is_err());
    }

    #[test]
    fn positions_are_checked_before_a_query_takes_them() {
        assert_eq!(
            position("0x0000002600000340002a").unwrap(),
            "0x0000002600000340002A"
        );
        for bad in [
            "0x12",
            "00000026000003400020",
            "0x0000002600000340002G",
            "0x1; DROP",
        ] {
            assert!(position(bad).is_err(), "{bad}");
        }
    }
}
