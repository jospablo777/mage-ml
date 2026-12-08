//! The MongoDB Singer destination (`mage-service singer destination mongodb`, ADR-0050):
//! MageML's `target_mongodb` run on singer-sdk's driver ([`mage_singer::sdk`]).
//!
//! Settings: `connection_string`, `db_name`, `table_name` (else each stream's collection is
//! its name, URL quoted), `add_record_metadata`.
//!
//! Records keep their fields' names. Each value is converted to its column's type when it is
//! not of it ([`mage_singer::coerce`]), then the record is validated (Draft 7 with formats)
//! and its date-time and date fields become BSON dates (UTC, milliseconds, as pymongo stores
//! them). Values are stored with pymongo's types: an integer as Int32 when it fits, else
//! Int64 (past 64 bits it fails), a float as Double, a dict as a document. A sink writes its
//! records every 100,000 and at the end:
//!
//! - with key properties, each record updates the document its keys select (`$set` of every
//!   field but `_id`), or inserts it, in `update` commands of up to 10,000 statements and
//!   12 MB, in order; an `_id` key that is an `ObjectId`'s hex text is the `ObjectId`;
//! - without, a record with an `_id` updates the document with that `_id` (kept as it is
//!   sent), or inserts it; the others are inserted.
//!
//! A stream with key properties (other than `_id`) gets an index on them when the
//! collection has none that serves them: without one, each upsert read the whole collection
//! (Python made none; 120,000 records took over 15 minutes).
//!
//! Different on purpose: one client for the run (Python made one per batch); a record with
//! an `_id` and no key properties is not inserted again (Python failed on the duplicate
//! `_id`: a MongoDB source's full table sync, which sends no keys, ran once); an update
//! command that failed because the connection was lost is sent again (upserts by key write
//! the same documents twice over); `ACTIVATE_VERSION` removes the documents of older versions
//! (Python ignored it, so a full table sync never removed a document its source lost).

use std::time::Duration;

use mage_singer::PyValue;
use mage_singer::SingerError;
use mage_singer::sdk::{SdkColumn, SdkSink, SdkWriter, VERSION_COLUMN};
use mongodb::bson::oid::ObjectId;
use mongodb::bson::{Bson, DateTime, Document, doc};
use mongodb::error::ErrorKind;
use mongodb::options::ClientOptions;
use mongodb::{Client, Database};
use tokio::runtime::Handle;

/// Statements per `update` command, and their bytes: a command is one BSON document of at
/// most 16 MB.
const UPDATES_PER_COMMAND: usize = 10_000;
const UPDATE_BYTES_PER_COMMAND: usize = 12 << 20;

pub struct SingerMongo {
    handle: Handle,
    client: Client,
    database: Database,
    db_name: String,
}

fn invalid(message: String) -> SingerError {
    SingerError::Invalid(message)
}

/// A driver error, retryable when the connection or the server was lost.
fn driver_error(doing: &str, e: &mongodb::error::Error) -> SingerError {
    let lost = matches!(
        *e.kind,
        ErrorKind::Io(_)
            | ErrorKind::ServerSelection { .. }
            | ErrorKind::ConnectionPoolCleared { .. }
    ) || e.contains_label("RetryableWriteError");
    let message = format!("MongoDB, {doing}: {e}");
    if lost {
        SingerError::Retryable(message)
    } else {
        SingerError::Invalid(message)
    }
}

fn setting(config: &PyValue, key: &str) -> Result<String, SingerError> {
    config
        .get(key)
        .and_then(PyValue::as_str)
        .filter(|v| !v.trim().is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            invalid(format!(
                "The MongoDB destination needs {key} in its config."
            ))
        })
}

impl SingerMongo {
    pub fn connect(handle: Handle, config: &PyValue) -> Result<SingerMongo, SingerError> {
        let uri = setting(config, "connection_string")?;
        let db_name = setting(config, "db_name")?;
        let client = handle.block_on(async {
            let mut options = ClientOptions::parse(&uri)
                .await
                .map_err(|e| invalid(format!("MongoDB connection_string: {e}")))?;
            // As the Python program passed them, over the URI's own.
            options.connect_timeout = Some(Duration::from_secs(2));
            options.retry_writes = Some(true);
            Client::with_options(options).map_err(|e| driver_error("connecting", &e))
        })?;
        let database = client.database(&db_name);
        Ok(SingerMongo {
            handle,
            client,
            database,
            db_name,
        })
    }

    /// `--test_connection`: the database must be there.
    pub fn check(&self) -> Result<(), SingerError> {
        let names = self
            .handle
            .block_on(async { self.client.list_database_names().await })
            .map_err(|e| driver_error("listing the databases", &e))?;
        if names.contains(&self.db_name) {
            Ok(())
        } else {
            Err(invalid("DB Name not found in client".into()))
        }
    }

    fn document(sink: &SdkSink, record: &PyValue) -> Result<Document, SingerError> {
        let PyValue::Dict(fields) = record else {
            return Err(invalid(format!(
                "Stream {}: a record is not an object.",
                sink.stream
            )));
        };
        let mut document = Document::new();
        for (name, value) in fields {
            let column = sink.columns.iter().find(|c| c.conformed == *name);
            let converted = match (column.and_then(date_column), value) {
                (Some(()), PyValue::Str(written)) => {
                    Bson::DateTime(date(written).ok_or_else(|| {
                        invalid(format!(
                            "Stream {}: {name} {written:?} is not a date.",
                            sink.stream
                        ))
                    })?)
                }
                _ => bson(value)
                    .map_err(|e| invalid(format!("Stream {}: {name}: {e}", sink.stream)))?,
            };
            document.insert(name.clone(), converted);
        }
        Ok(document)
    }

    /// Each document updates the one its `keys` select, or is inserted. With `object_ids`,
    /// an `_id` key holding an `ObjectId`'s hex text selects that `ObjectId`.
    fn upsert(
        &self,
        sink: &SdkSink,
        documents: Vec<Document>,
        keys: &[String],
        object_ids: bool,
    ) -> Result<(), SingerError> {
        let mut statements = Vec::with_capacity(documents.len().min(UPDATES_PER_COMMAND));
        let mut bytes = 0;
        for mut document in documents {
            let mut filter = Document::new();
            for key in keys {
                let value = document.get(key).cloned().unwrap_or(Bson::Null);
                let value = match value {
                    // ObjectId.is_valid: 24 hex digits.
                    Bson::String(text) if object_ids && key == "_id" && text.len() == 24 => {
                        match ObjectId::parse_str(&text) {
                            Ok(id) => Bson::ObjectId(id),
                            Err(_) => Bson::String(text),
                        }
                    }
                    other => other,
                };
                filter.insert(key.clone(), value);
            }
            document.remove("_id");
            let statement = doc! {"q": filter, "u": {"$set": document}, "upsert": true};
            let size = statement
                .to_vec()
                .map_err(|e| invalid(format!("Stream {}: a record: {e}", sink.stream)))?
                .len();
            if !statements.is_empty()
                && (statements.len() == UPDATES_PER_COMMAND
                    || bytes + size > UPDATE_BYTES_PER_COMMAND)
            {
                self.update(sink, std::mem::take(&mut statements))?;
                bytes = 0;
            }
            bytes += size;
            statements.push(statement);
        }
        if !statements.is_empty() {
            self.update(sink, statements)?;
        }
        Ok(())
    }

    /// One ordered `update` command; a write error fails the batch.
    fn update(&self, sink: &SdkSink, statements: Vec<Document>) -> Result<(), SingerError> {
        let command = doc! {"update": &sink.table, "updates": statements, "ordered": true};
        let reply = self
            .handle
            .block_on(async { self.database.run_command(command).await })
            .map_err(|e| driver_error(&format!("updating {}", sink.table), &e))?;
        if let Ok(errors) = reply.get_array("writeErrors")
            && let Some(Bson::Document(first)) = errors.first()
        {
            return Err(invalid(format!(
                "MongoDB, updating {}: {} (code {}, statement {} of the command)",
                sink.table,
                first.get_str("errmsg").unwrap_or("a write error"),
                first.get("code").map(Bson::to_string).unwrap_or_default(),
                first.get("index").map(Bson::to_string).unwrap_or_default(),
            )));
        }
        if let Ok(error) = reply.get_document("writeConcernError") {
            return Err(SingerError::Retryable(format!(
                "MongoDB, updating {}: write concern: {}",
                sink.table,
                error.get_str("errmsg").unwrap_or("not satisfied")
            )));
        }
        Ok(())
    }
}

/// A column whose values became BSON dates: date-time and date (a time stays text).
fn date_column(column: &SdkColumn) -> Option<()> {
    matches!(column.datelike.as_deref(), Some("date-time" | "date")).then_some(())
}

/// `YYYY-MM-DD HH:MM:SS.ffffff` (UTC, as [`mage_singer::datelike::written`] gives it) in
/// milliseconds since 1970, as pymongo truncates a datetime.
fn date(written: &str) -> Option<DateTime> {
    let bytes = written.as_bytes();
    if bytes.len() != 26 {
        return None;
    }
    let number = |range: std::ops::Range<usize>| written.get(range)?.parse::<i64>().ok();
    let (year, month, day) = (number(0..4)?, number(5..7)?, number(8..10)?);
    let (hour, minute, second, micro) = (
        number(11..13)?,
        number(14..16)?,
        number(17..19)?,
        number(20..26)?,
    );
    // Days from 1970-01-01 (Howard Hinnant's days_from_civil).
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let seconds = days * 86_400 + hour * 3_600 + minute * 60 + second;
    Some(DateTime::from_millis(seconds * 1_000 + micro / 1_000))
}

/// A value as pymongo stores it.
fn bson(value: &PyValue) -> Result<Bson, String> {
    Ok(match value {
        PyValue::Null => Bson::Null,
        PyValue::Bool(b) => Bson::Boolean(*b),
        PyValue::Int(digits) => match digits.parse::<i64>() {
            Ok(n) => match i32::try_from(n) {
                Ok(small) => Bson::Int32(small),
                Err(_) => Bson::Int64(n),
            },
            Err(_) => {
                return Err(format!(
                    "{digits}: MongoDB can only handle up to 8-byte ints"
                ));
            }
        },
        PyValue::Float(f) => Bson::Double(*f),
        PyValue::Decimal(text) => {
            Bson::Double(text.parse().map_err(|_| format!("{text}: not a number"))?)
        }
        PyValue::Str(s) => Bson::String(s.clone()),
        PyValue::List(items) => Bson::Array(items.iter().map(bson).collect::<Result<_, _>>()?),
        PyValue::Dict(pairs) => {
            let mut document = Document::new();
            for (key, item) in pairs {
                document.insert(key.clone(), bson(item)?);
            }
            Bson::Document(document)
        }
    })
}

impl SingerMongo {
    /// Whether an index serves the key's equality filter: plain fields that start with the
    /// keys (in any order), over every document, with the default collation.
    async fn keys_indexed(&self, sink: &SdkSink) -> Result<bool, SingerError> {
        use futures_util::StreamExt;

        let collection = self.database.collection::<Document>(&sink.table);
        let mut indexes = match collection.list_indexes().await {
            Ok(cursor) => cursor,
            // No collection yet: no index.
            Err(e) if matches!(&*e.kind, ErrorKind::Command(c) if c.code == 26) => {
                return Ok(false);
            }
            Err(e) => {
                return Err(driver_error(
                    &format!("reading the indexes of {}", sink.table),
                    &e,
                ));
            }
        };
        while let Some(index) = indexes.next().await {
            let index = index
                .map_err(|e| driver_error(&format!("reading the indexes of {}", sink.table), &e))?;
            let plain = index.options.as_ref().is_none_or(|o| {
                o.partial_filter_expression.is_none()
                    && o.collation.is_none()
                    && o.sparse != Some(true)
            });
            let fields: Vec<&str> = index.keys.keys().map(String::as_str).collect();
            let numeric = index
                .keys
                .values()
                .take(sink.keys.len())
                .all(|v| matches!(v, Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_)));
            if plain
                && numeric
                && fields.len() >= sink.keys.len()
                && sink
                    .keys
                    .iter()
                    .all(|k| fields[..sink.keys.len()].contains(&k.as_str()))
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

impl SdkWriter for SingerMongo {
    /// A collection is made by its first write. A stream with key properties gets an index
    /// on them, unless one serves them: each record's upsert finds its document by them, and
    /// without an index every one of them read the whole collection.
    fn setup(&mut self, sink: &SdkSink) -> Result<(), SingerError> {
        if sink.keys.is_empty() || sink.keys.iter().any(|k| k == "_id") {
            return Ok(());
        }
        self.handle.block_on(async {
            if self.keys_indexed(sink).await? {
                return Ok(());
            }
            let mut keys = Document::new();
            for key in &sink.keys {
                keys.insert(key.clone(), 1);
            }
            let index = mongodb::IndexModel::builder().keys(keys).build();
            self.database
                .collection::<Document>(&sink.table)
                .create_index(index)
                .await
                .map(|_| ())
                .map_err(|e| driver_error(&format!("indexing the keys of {}", sink.table), &e))
        })
    }

    fn write(&mut self, sink: &SdkSink, records: &[PyValue]) -> Result<u64, SingerError> {
        let documents = records
            .iter()
            .map(|r| Self::document(sink, r))
            .collect::<Result<Vec<_>, _>>()?;
        if documents.is_empty() {
            return Ok(0);
        }
        if !sink.keys.is_empty() {
            self.upsert(sink, documents, &sink.keys, true)?;
            return Ok(records.len() as u64);
        }
        // Without key properties, a document with an _id (a copy from MongoDB: its source
        // sends none) replaces the one with that _id, as it is, so a sync runs again; the
        // others are inserted.
        let (with_ids, without): (Vec<Document>, Vec<Document>) =
            documents.into_iter().partition(|d| d.contains_key("_id"));
        if !with_ids.is_empty() {
            self.upsert(sink, with_ids, &["_id".to_string()], false)?;
        }
        if !without.is_empty() {
            let collection = self.database.collection::<Document>(&sink.table);
            // Not tried again by the run: without keys, a second insert would duplicate the
            // documents (the driver retries a write once where the server allows it).
            self.handle
                .block_on(async { collection.insert_many(without).ordered(true).await })
                .map_err(|e| invalid(format!("MongoDB, inserting into {}: {e}", sink.table)))?;
        }
        Ok(records.len() as u64)
    }

    fn reconnect(&mut self) -> Result<(), SingerError> {
        // The driver's pool opens new connections itself.
        Ok(())
    }

    fn datelike(&self, column: &SdkColumn, text: &str) -> Result<PyValue, SingerError> {
        match column.datelike.as_deref() {
            Some("time") | None => Ok(PyValue::Str(text.to_string())),
            Some(_) => mage_singer::datelike::written(text)
                .map(PyValue::Str)
                .map_err(|e| e.into_error(&column.name, text)),
        }
    }

    fn activate_version(&mut self, sink: &SdkSink, version: i64) -> Result<(), SingerError> {
        let collection = self.database.collection::<Document>(&sink.table);
        let older = doc! {"$or": [
            {VERSION_COLUMN: {"$lt": version}},
            {VERSION_COLUMN: Bson::Null},
        ]};
        self.handle
            .block_on(async { collection.delete_many(older).await })
            .map_err(|e| {
                driver_error(&format!("removing older versions from {}", sink.table), &e)
            })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_in_milliseconds_as_pymongo_truncates_them() {
        let ms = |text: &str| date(text).unwrap().timestamp_millis();
        assert_eq!(ms("1970-01-01 00:00:00.000000"), 0);
        assert_eq!(ms("2024-01-02 01:04:05.123456"), 1_704_157_445_123);
        assert_eq!(ms("1969-12-31 23:59:59.999500"), -1);
        assert_eq!(ms("0001-01-01 00:00:00.000000"), -62_135_596_800_000);
        assert_eq!(ms("9999-12-31 23:59:59.999999"), 253_402_300_799_999);
        assert!(date("2024-01-02").is_none());
    }

    #[test]
    fn values_take_pymongo_types() {
        let of = |text: &str| bson(&PyValue::parse(text).unwrap());
        assert_eq!(of("2147483647").unwrap(), Bson::Int32(i32::MAX));
        assert_eq!(of("2147483648").unwrap(), Bson::Int64(1 << 31));
        assert_eq!(of("-9223372036854775808").unwrap(), Bson::Int64(i64::MIN));
        assert!(of("9223372036854775808").is_err());
        assert_eq!(of("1.0").unwrap(), Bson::Double(1.0));
        assert_eq!(
            of(r#"{"b": [1, null], "a": true}"#).unwrap(),
            Bson::Document(doc! {"b": [1, Bson::Null], "a": true})
        );
    }
}
