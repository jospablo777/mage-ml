//! `LOG_BASED` DynamoDB streams (`SINGER_GAPS` C3; MageML's Python source read `FULL_TABLE` only):
//! the table's changes read from its DynamoDB stream, as singer-io's tap-dynamodb reads them.
//!
//! The first sync scans the table, then bookmarks the table's stream
//! (`initial_full_table_complete`, `stream_arn`). Each later sync reads every shard of the
//! stream, a parent before its children (DynamoDB keeps an item's changes in order within
//! the shards of its key): from after the shard's last sequence number read
//! (`shard_seq_numbers`), from the oldest change the stream keeps for a shard not read
//! before. A closed shard read to its end is `finished_shards`; an open one is read until
//! it has nothing more, or past a change made after the sync began. Changes made before the
//! first scan come again, which the destination's upserts on the key make harmless.
//!
//! An insert or a modify is the new image; a remove is the old image, or the keys, with
//! `_mage_deleted_at`. Values are read as a scan reads them ([`crate::values`]).
//!
//! Refused by name: a table without a stream, or one whose view has no new image
//! (`KEYS_ONLY`, `OLD_IMAGE`); a bookmark the stream no longer has (it keeps 24 hours of
//! changes, and a stream turned off and on again is a new one), which needs the state
//! deleted so the table is scanned again.

use std::collections::HashSet;

use mage_singer::destination::utc_now_text;
use mage_singer::source::{DELETED_COLUMN, Log, StreamPlan};
use mage_singer::{PyValue, SingerError};

use crate::singer_source::DynamoSource;
use crate::values;

/// Bookmark keys, as tap-dynamodb names them.
const COMPLETE: &str = "initial_full_table_complete";
const SEQUENCES: &str = "shard_seq_numbers";
const FINISHED: &str = "finished_shards";
const STREAM: &str = "stream_arn";
/// Changes asked for at a time (`GetRecords`' most).
const PAGE: u64 = 1000;
/// Empty pages in a row after which an open shard is taken as read: DynamoDB may answer
/// empty pages before a shard's later changes, and an open shard's end answers them forever.
const OPEN_EMPTY_PAGES: u32 = 3;
/// Empty pages in a row a closed shard may answer before its end.
const CLOSED_EMPTY_PAGES: u32 = 100;
/// A STATE line after this many changes.
const STATE_EVERY: u64 = 1000;

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

fn str_(text: &str) -> PyValue {
    PyValue::Str(text.into())
}

/// A stream's bookmark in the state, or an empty one.
fn bookmark_of(state: &PyValue, id: &str) -> PyValue {
    state
        .get("bookmarks")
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

fn write(out: &mut dyn std::io::Write, text: &str) -> Result<(), SingerError> {
    out.write_all(text.as_bytes())
        .and_then(|()| out.flush())
        .map_err(|e| invalid(format!("writing the lines: {e}")))
}

/// The SCHEMA line of a `LOG_BASED` stream: the plan's, with `_mage_deleted_at`, `LOG_BASED` as
/// its replication method, and the key as its unique constraint unless the catalog names
/// one.
pub(crate) fn schema_line(plan: &StreamPlan) -> Result<String, SingerError> {
    let mut line = PyValue::parse(&plan.schema_line)?;
    if let Some(PyValue::Dict(properties)) = line
        .get("schema")
        .and_then(|s| s.get("properties"))
        .cloned()
    {
        let mut properties = properties;
        properties.retain(|(name, _)| name != DELETED_COLUMN);
        properties.push((
            DELETED_COLUMN.into(),
            PyValue::parse(r#"{"format": "date-time", "type": ["null", "string"]}"#)?,
        ));
        if let Some(mut schema) = line.get("schema").cloned() {
            schema.set("properties", PyValue::Dict(properties));
            line.set("schema", schema);
        }
    }
    line.set("replication_method", str_("LOG_BASED"));
    // Changes come again (the stream's start after the first scan, a read cut short): the
    // destination upserts them on the key, as the MongoDB source's LOG_BASED streams.
    if !line.get("unique_constraints").is_some_and(PyValue::truthy)
        && let Some(keys) = line.get("key_properties").filter(|k| k.truthy()).cloned()
    {
        line.set("unique_constraints", keys);
        line.set("unique_conflict_method", str_("UPDATE"));
    }
    Ok(line.simplejson())
}

/// The table's stream: its ARN, refused when there is none or it has no new image.
fn table_stream(table: &PyValue, id: &str) -> Result<String, SingerError> {
    let specification = table.get("StreamSpecification");
    let enabled = specification
        .and_then(|s| s.get("StreamEnabled"))
        .is_some_and(PyValue::truthy);
    let arn = table
        .get("LatestStreamArn")
        .and_then(PyValue::as_str)
        .filter(|_| enabled);
    let Some(arn) = arn else {
        return Err(invalid(format!(
            "Stream {id}: LOG_BASED reads the table's DynamoDB stream, which is off. Turn it \
             on with the view NEW_AND_OLD_IMAGES (or NEW_IMAGE)."
        )));
    };
    let view = specification
        .and_then(|s| s.get("StreamViewType"))
        .and_then(PyValue::as_str)
        .unwrap_or_default();
    if !matches!(view, "NEW_AND_OLD_IMAGES" | "NEW_IMAGE") {
        return Err(invalid(format!(
            "Stream {id}: the table's DynamoDB stream has the view {view}, which holds no \
             new image of a changed item. Set it to NEW_AND_OLD_IMAGES (or NEW_IMAGE)."
        )));
    }
    Ok(arn.to_string())
}

/// A shard of the stream.
struct Shard {
    id: String,
    parent: Option<String>,
    /// A closed shard has an end; an open one is still written to.
    closed: bool,
}

/// Shards in the order they are read: each after its parent when the parent is listed.
fn ordered(shards: Vec<Shard>) -> Vec<Shard> {
    let listed: HashSet<String> = shards.iter().map(|s| s.id.clone()).collect();
    let mut placed: HashSet<String> = HashSet::new();
    let mut left = shards;
    let mut out = Vec::with_capacity(left.len());
    while !left.is_empty() {
        let before = left.len();
        let (ready, waiting): (Vec<Shard>, Vec<Shard>) = left.into_iter().partition(|s| {
            s.parent
                .as_ref()
                .is_none_or(|p| !listed.contains(p) || placed.contains(p))
        });
        for shard in &ready {
            placed.insert(shard.id.clone());
        }
        out.extend(ready);
        left = waiting;
        if left.len() == before {
            // A cycle cannot happen; read what is left in DynamoDB's order.
            out.extend(left);
            break;
        }
    }
    out
}

impl DynamoSource {
    /// The stream's shards (`DescribeStream`, every page).
    fn shards(&self, arn: &str) -> Result<Vec<Shard>, SingerError> {
        let mut shards = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let mut body = vec![("StreamArn".to_string(), str_(arn))];
            if let Some(after) = after.take() {
                body.push(("ExclusiveStartShardId".into(), PyValue::Str(after)));
            }
            let answer = self.call_streams("DescribeStream", &PyValue::Dict(body))?;
            let description = answer.get("StreamDescription");
            for shard in description
                .and_then(|d| d.get("Shards"))
                .and_then(PyValue::as_list)
                .unwrap_or_default()
            {
                let Some(id) = shard.get("ShardId").and_then(PyValue::as_str) else {
                    continue;
                };
                shards.push(Shard {
                    id: id.to_string(),
                    parent: shard
                        .get("ParentShardId")
                        .and_then(PyValue::as_str)
                        .map(str::to_string),
                    closed: shard
                        .get("SequenceNumberRange")
                        .and_then(|r| r.get("EndingSequenceNumber"))
                        .is_some_and(PyValue::truthy),
                });
            }
            match description
                .and_then(|d| d.get("LastEvaluatedShardId"))
                .and_then(PyValue::as_str)
            {
                Some(last) => after = Some(last.to_string()),
                None => return Ok(shards),
            }
        }
    }

    fn iterator(
        &self,
        id: &str,
        arn: &str,
        shard: &str,
        after: Option<&str>,
    ) -> Result<Option<String>, SingerError> {
        let mut body = vec![
            ("StreamArn".to_string(), str_(arn)),
            ("ShardId".into(), str_(shard)),
        ];
        match after {
            Some(sequence) => {
                body.push(("ShardIteratorType".into(), str_("AFTER_SEQUENCE_NUMBER")));
                body.push(("SequenceNumber".into(), str_(sequence)));
            }
            None => body.push(("ShardIteratorType".into(), str_("TRIM_HORIZON"))),
        }
        match self.call_streams("GetShardIterator", &PyValue::Dict(body)) {
            Ok(answer) => Ok(answer
                .get("ShardIterator")
                .and_then(PyValue::as_str)
                .map(str::to_string)),
            Err(SingerError::Invalid(message)) if message.contains("TrimmedDataAccess") => {
                Err(gone(id))
            }
            Err(e) => Err(e),
        }
    }

    /// Writes the changes of a `LOG_BASED` stream after its bookmark; the changes written.
    pub(crate) fn changes(
        &self,
        plan: &StreamPlan,
        table: &PyValue,
        state: &PyValue,
        out: &mut dyn std::io::Write,
        log: Log<'_>,
    ) -> Result<u64, SingerError> {
        let id = plan.tap_stream_id.as_str();
        let arn = table_stream(table, id)?;
        let mut bookmark = bookmark_of(state, id);
        let started = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs_f64();
        write(out, &format!("{}\n", schema_line(plan)?))?;
        let shards = ordered(self.shards(&arn)?);
        let listed: HashSet<&str> = shards.iter().map(|s| s.id.as_str()).collect();
        let mut sequences: Vec<(String, PyValue)> = bookmark
            .get(SEQUENCES)
            .and_then(PyValue::as_dict)
            .map(<[_]>::to_vec)
            .unwrap_or_default();
        // A shard bookmarked part way that the stream no longer lists lost its changes.
        if let Some((gone_shard, _)) = sequences.iter().find(|(s, _)| !listed.contains(s.as_str()))
        {
            log(
                "WARNING",
                &format!("Stream {id}: shard {gone_shard} is no longer in the table's stream."),
                PyValue::Dict(Vec::new()),
            );
            return Err(gone(id));
        }
        let mut finished: Vec<String> = bookmark
            .get(FINISHED)
            .and_then(PyValue::as_list)
            .unwrap_or_default()
            .iter()
            .filter_map(PyValue::as_str)
            .filter(|s| listed.contains(s))
            .map(str::to_string)
            .collect();
        log(
            "INFO",
            &format!(
                "Reading the changes of {id} from its stream: {} shard(s), {} finished.",
                shards.len(),
                finished.len()
            ),
            PyValue::Dict(vec![("stream".into(), str_(id))]),
        );
        let mut written = 0u64;
        for shard in &shards {
            if finished.contains(&shard.id) {
                continue;
            }
            let after = sequences
                .iter()
                .find(|(s, _)| *s == shard.id)
                .and_then(|(_, v)| v.as_str().map(str::to_string));
            let mut iterator = self.iterator(id, &arn, &shard.id, after.as_deref())?;
            let mut empty = 0u32;
            let mut last = after.clone();
            let mut read_all = false;
            while let Some(current) = iterator.take() {
                let page = self.call_streams(
                    "GetRecords",
                    &PyValue::Dict(vec![
                        ("ShardIterator".into(), PyValue::Str(current)),
                        ("Limit".into(), PyValue::Int(PAGE.to_string())),
                    ]),
                );
                let page = match page {
                    Ok(page) => page,
                    // An iterator lasts 15 minutes: a new one from the last change read.
                    Err(SingerError::Invalid(message))
                        if message.contains("ExpiredIteratorException") =>
                    {
                        iterator = self.iterator(id, &arn, &shard.id, last.as_deref())?;
                        continue;
                    }
                    Err(SingerError::Invalid(message)) if message.contains("TrimmedDataAccess") => {
                        return Err(gone(id));
                    }
                    Err(e) => return Err(e),
                };
                let records = page
                    .get("Records")
                    .and_then(PyValue::as_list)
                    .unwrap_or_default();
                let mut past_start = false;
                for change in records {
                    let detail = change.get("dynamodb");
                    let kind = change.get("eventName").and_then(PyValue::as_str);
                    let (image, deleted) = match kind {
                        Some("REMOVE") => (
                            detail
                                .and_then(|d| d.get("OldImage").or_else(|| d.get("Keys")))
                                .cloned(),
                            true,
                        ),
                        _ => (detail.and_then(|d| d.get("NewImage")).cloned(), false),
                    };
                    let image = image.unwrap_or(PyValue::Dict(Vec::new()));
                    let mut record = Vec::with_capacity(plan.columns.len() + 1);
                    for column in &plan.columns {
                        let value = match image.get(column) {
                            Some(attribute) => values::value(attribute).map_err(|e| {
                                invalid(format!("Stream {id}, attribute {column}: {e}"))
                            })?,
                            None => PyValue::Null,
                        };
                        record.push((column.clone(), value));
                    }
                    record.push((
                        DELETED_COLUMN.into(),
                        if deleted {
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
                    if let Some(sequence) = detail
                        .and_then(|d| d.get("SequenceNumber"))
                        .and_then(PyValue::as_str)
                    {
                        last = Some(sequence.to_string());
                    }
                    let at = detail
                        .and_then(|d| d.get("ApproximateCreationDateTime"))
                        .and_then(|t| match t {
                            PyValue::Int(digits) => digits.parse::<f64>().ok(),
                            PyValue::Float(f) => Some(*f),
                            PyValue::Decimal(text) => text.parse::<f64>().ok(),
                            _ => None,
                        });
                    past_start |= at.is_some_and(|at| at > started);
                    if written.is_multiple_of(STATE_EVERY) {
                        if let Some(sequence) = &last {
                            set_sequence(&mut sequences, &shard.id, sequence);
                        }
                        save(&mut bookmark, &arn, &sequences, &finished);
                        write(out, &state_line(id, &bookmark))?;
                    }
                }
                empty = if records.is_empty() { empty + 1 } else { 0 };
                iterator = page
                    .get("NextShardIterator")
                    .and_then(PyValue::as_str)
                    .map(str::to_string);
                if iterator.is_none() {
                    // A closed shard read to its end.
                    read_all = true;
                    break;
                }
                if past_start
                    || (!shard.closed && empty >= OPEN_EMPTY_PAGES)
                    || (shard.closed && empty >= CLOSED_EMPTY_PAGES)
                {
                    break;
                }
            }
            if read_all {
                sequences.retain(|(s, _)| *s != shard.id);
                finished.push(shard.id.clone());
            } else if let Some(sequence) = &last {
                set_sequence(&mut sequences, &shard.id, sequence);
            }
            save(&mut bookmark, &arn, &sequences, &finished);
            write(out, &state_line(id, &bookmark))?;
        }
        Ok(written)
    }

    /// Before a `LOG_BASED` stream's first scan: the table has a stream to read next.
    pub(crate) fn scanned_check(&self, id: &str, table: &PyValue) -> Result<(), SingerError> {
        table_stream(table, id).map(|_| ())
    }

    /// After a `LOG_BASED` stream's first scan: the bookmark that sends the next sync to its
    /// DynamoDB stream.
    pub(crate) fn scanned(
        &self,
        id: &str,
        table: &PyValue,
        out: &mut dyn std::io::Write,
    ) -> Result<(), SingerError> {
        let arn = table_stream(table, id)?;
        let mut bookmark = PyValue::Dict(vec![(COMPLETE.into(), PyValue::Bool(true))]);
        save(&mut bookmark, &arn, &[], &[]);
        write(out, &state_line(id, &bookmark))
    }
}

/// Whether a `LOG_BASED` stream reads its changes (else it scans the table first): its first
/// scan done, on the table's current stream.
pub(crate) fn reads_changes(state: &PyValue, id: &str, table: &PyValue) -> bool {
    let bookmark = bookmark_of(state, id);
    bookmark.get(COMPLETE) == Some(&PyValue::Bool(true))
        && bookmark.get(STREAM).and_then(PyValue::as_str)
            == table.get("LatestStreamArn").and_then(PyValue::as_str)
}

fn set_sequence(sequences: &mut Vec<(String, PyValue)>, shard: &str, sequence: &str) {
    match sequences.iter_mut().find(|(s, _)| s == shard) {
        Some(entry) => entry.1 = str_(sequence),
        None => sequences.push((shard.to_string(), str_(sequence))),
    }
}

fn save(bookmark: &mut PyValue, arn: &str, sequences: &[(String, PyValue)], finished: &[String]) {
    bookmark.set(STREAM, str_(arn));
    bookmark.set(SEQUENCES, PyValue::Dict(sequences.to_vec()));
    bookmark.set(
        FINISHED,
        PyValue::List(finished.iter().map(|s| str_(s)).collect()),
    );
}

fn gone(id: &str) -> SingerError {
    invalid(format!(
        "Stream {id}: the table's DynamoDB stream no longer has the changes after the \
         bookmark (it keeps 24 hours of them, and a stream turned off and on again is a new \
         one). Delete the stream's state to scan the table again."
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shard(id: &str, parent: Option<&str>) -> Shard {
        Shard {
            id: id.into(),
            parent: parent.map(str::to_string),
            closed: false,
        }
    }

    #[test]
    fn parents_are_read_before_their_children() {
        let order: Vec<String> = ordered(vec![
            shard("c2", Some("b")),
            shard("b", Some("a")),
            shard("c1", Some("b")),
            shard("a", None),
            // Its parent expired: read as a root.
            shard("x", Some("gone")),
        ])
        .into_iter()
        .map(|s| s.id)
        .collect();
        assert_eq!(order, ["a", "x", "b", "c2", "c1"]);
    }

    #[test]
    fn a_table_without_a_new_image_is_refused_by_name() {
        let table = |spec: &str| {
            PyValue::parse(&format!(
                r#"{{"LatestStreamArn": "arn:s", "StreamSpecification": {spec}}}"#
            ))
            .unwrap()
        };
        assert_eq!(
            table_stream(
                &table(r#"{"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}"#),
                "t"
            )
            .unwrap(),
            "arn:s"
        );
        let refused = |spec: &str| table_stream(&table(spec), "t").unwrap_err().to_string();
        assert!(refused(r#"{"StreamEnabled": false}"#).contains("which is off"));
        assert!(
            refused(r#"{"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"}"#)
                .contains("view KEYS_ONLY")
        );
        let none = PyValue::parse("{}").unwrap();
        assert!(table_stream(&none, "t").is_err());
    }

    #[test]
    fn changes_are_read_on_the_tables_current_stream_after_its_first_scan() {
        let table = PyValue::parse(r#"{"LatestStreamArn": "arn:new"}"#).unwrap();
        let state = |bookmark: &str| {
            PyValue::parse(&format!(r#"{{"bookmarks": {{"t": {bookmark}}}}}"#)).unwrap()
        };
        assert!(reads_changes(
            &state(r#"{"initial_full_table_complete": true, "stream_arn": "arn:new"}"#),
            "t",
            &table
        ));
        // A stream turned off and on again: the table is scanned again.
        assert!(!reads_changes(
            &state(r#"{"initial_full_table_complete": true, "stream_arn": "arn:old"}"#),
            "t",
            &table
        ));
        assert!(!reads_changes(&state("{}"), "t", &table));
    }
}
