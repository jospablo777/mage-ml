//! The MongoDB Singer source (`mage-service singer source mongodb`, ADR-0050): MageML's
//! `sources/mongodb` and its `tap_mongodb`, on the engine.
//!
//! Settings: `host` (a name, or a `mongodb://` or `mongodb+srv://` URI), `port`, `user`,
//! `password`, `database`, `authSource`, `authMechanism`, `replica_set`,
//! `direct_connection` (`"true"`), `ssl` (`"true"`), `verify_mode` (`"true"`),
//! `discover_sample_size` (0: every document), `include_schemas_in_destination_stream_name`.
//!
//! Discovery types each top-level field by the BSON types of its values over every document
//! (or a `$sample`); a sync writes the tap's lines: a STATE with the stream syncing, its
//! SCHEMA, then `FULL_TABLE` (every document by `_id`, resumable from `last_id_fetched` up to
//! the `max_id_value` it started with, versions and `ACTIVATE_VERSION`) or INCREMENTAL (from
//! the `replication_key_value` bookmark, `$gte`), a STATE every 1,000 documents, and a last
//! STATE. Values as the tap wrote them: `ObjectIds` as hex, dates as
//! `YYYY-MM-DDTHH:MM:SS.ffffffZ`, binary as base64, Decimal128 as its exact decimal, regular
//! expressions, code and `DBRefs` as objects; `MinKey` and `MaxKey` fields left out.
//!
//! `LOG_BASED` reads the collection's change stream (the Python source failed on it, I-725):
//! the first run copies the collection and keeps the stream's position, the next ones read
//! the changes after it.

use std::io::Write;
use std::time::Duration;

use base64::Engine as _;
use futures_util::StreamExt;
use mage_singer::{PyValue, SingerError};
use mongodb::bson::oid::ObjectId;
use mongodb::bson::spec::BinarySubtype;
use mongodb::bson::{Binary, Bson, DateTime, Document, Timestamp, doc};
use mongodb::options::{ClientOptions, Credential, ServerAddress, Tls, TlsOptions};
use mongodb::{Client, Database};
use tokio::runtime::Handle;

/// Documents between STATE lines (`UPDATE_BOOKMARK_PERIOD`).
const STATE_EVERY: u64 = 1_000;

/// A `LOG_BASED` stream's bookmark: its change stream's resume token (`_data`).
const TOKEN: &str = "resume_token";

/// A `LOG_BASED` change that deleted its document: when (the column the PostgreSQL source
/// writes too).
const DELETED_COLUMN: &str = mage_singer::source::DELETED_COLUMN;

pub type Log<'a> = &'a mut dyn FnMut(&str, &str, PyValue);

fn invalid(message: String) -> SingerError {
    SingerError::Invalid(message)
}

fn driver(doing: &str, e: &mongodb::error::Error) -> SingerError {
    SingerError::Invalid(format!("MongoDB, {doing}: {e}"))
}

/// A read that failed on the way, not on the query: a connection that dropped, a pool the
/// driver cleared, a server it could not reach. The read continues on a new cursor after
/// the last document written (I-868); before, a dropped connection failed the whole sync.
fn retryable(e: &mongodb::error::Error) -> bool {
    use mongodb::error::ErrorKind;
    matches!(
        e.kind.as_ref(),
        ErrorKind::Io(_)
            | ErrorKind::ConnectionPoolCleared { .. }
            | ErrorKind::ServerSelection { .. }
    ) || e.contains_label(mongodb::error::RETRYABLE_ERROR)
        || e.contains_label("RetryableReadError")
}

/// Whether to try a failed read again (and after how long); logs why it waits.
fn again(
    policy: &mage_singer::RetryPolicy,
    failures: u32,
    error: &mongodb::error::Error,
    id: &str,
    log: &mut Log<'_>,
) -> Option<std::time::Duration> {
    if !retryable(error) || failures > policy.retries {
        return None;
    }
    let wait = policy.wait(failures);
    log(
        "WARNING",
        &format!(
            "MongoDB, reading {id}: {error}; the read continues in {:.1} s after the last \
             document read (retry {failures} of {})",
            wait.as_secs_f64(),
            policy.retries
        ),
        PyValue::Dict(Vec::new()),
    );
    Some(wait)
}

fn text(config: &PyValue, key: &str) -> Option<String> {
    match config.get(key)? {
        PyValue::Null => None,
        PyValue::Str(s) if s.is_empty() => None,
        PyValue::Str(s) => Some(s.clone()),
        other => other.py_str(),
    }
}

fn is_true(config: &PyValue, key: &str) -> bool {
    match config.get(key) {
        Some(PyValue::Bool(b)) => *b,
        Some(PyValue::Str(s)) => s.eq_ignore_ascii_case("true"),
        _ => false,
    }
}

pub struct MongoSource {
    handle: Handle,
    database: Database,
    database_name: String,
    with_database: bool,
}

impl MongoSource {
    /// `build_client`: the settings as pymongo took them.
    pub fn connect(handle: Handle, config: &PyValue) -> Result<MongoSource, SingerError> {
        let database_name = text(config, "database")
            .ok_or_else(|| invalid("The MongoDB source needs database in its config.".into()))?;
        let host = text(config, "host").unwrap_or_else(|| "localhost".into());
        let port = match text(config, "port") {
            Some(port) => Some(
                port.parse::<u16>()
                    .map_err(|_| invalid(format!("MongoDB port {port} is not a port.")))?,
            ),
            None => None,
        };
        let client = handle.block_on(async {
            let mut options = if host.contains("://") {
                ClientOptions::parse(&host)
                    .await
                    .map_err(|e| invalid(format!("MongoDB host {host}: {e}")))?
            } else {
                let mut options = ClientOptions::default();
                options.hosts = vec![ServerAddress::Tcp {
                    host: host.clone(),
                    port: port.or(Some(27017)),
                }];
                options
            };
            if let Some(user) = text(config, "user") {
                let mut credential = Credential::default();
                credential.username = Some(user);
                credential.password = text(config, "password");
                credential.source = text(config, "authSource");
                if let Some(mechanism) = text(config, "authMechanism") {
                    credential.mechanism =
                        Some(mechanism.parse().map_err(|e| {
                            invalid(format!("MongoDB authMechanism {mechanism}: {e}"))
                        })?);
                }
                options.credential = Some(credential);
            }
            if let Some(set) = text(config, "replica_set") {
                options.repl_set_name = Some(set);
            }
            if is_true(config, "direct_connection") {
                options.direct_connection = Some(true);
            }
            if is_true(config, "ssl") {
                // verify_mode is "true" unless set otherwise.
                let verify = text(config, "verify_mode").is_none_or(|v| v == "true");
                let mut tls = TlsOptions::default();
                tls.allow_invalid_certificates = Some(!verify);
                options.tls = Some(Tls::Enabled(tls));
            }
            options
                .server_selection_timeout
                .get_or_insert(Duration::from_secs(30));
            Client::with_options(options).map_err(|e| driver("connecting", &e))
        })?;
        let database = client.database(&database_name);
        Ok(MongoSource {
            handle,
            database,
            database_name,
            with_database: is_true(config, "include_schemas_in_destination_stream_name"),
        })
    }

    /// `--test_connection`: the server answers.
    pub fn check(&self) -> Result<(), SingerError> {
        self.handle
            .block_on(async { self.database.run_command(doc! {"buildInfo": 1}).await })
            .map(|_| ())
            .map_err(|e| driver("connecting", &e))
    }

    fn collection_names(&self, streams: Option<&[String]>) -> Result<Vec<String>, SingerError> {
        if let Some(streams) = streams.filter(|s| !s.is_empty()) {
            return Ok(streams.to_vec());
        }
        let names = self
            .handle
            .block_on(async { self.database.list_collection_names().await })
            .map_err(|e| driver("listing the collections", &e))?;
        Ok(names
            .into_iter()
            .filter(|n| !n.starts_with("system."))
            .collect())
    }

    /// `--discover`: the catalog (`extract_schema` and `column_schema`).
    pub fn discover(
        &self,
        streams: Option<&[String]>,
        sample_size: u64,
    ) -> Result<PyValue, SingerError> {
        let mut entries = Vec::new();
        for name in self.collection_names(streams)? {
            let collection = self.database.collection::<Document>(&name);
            let mut fields: Vec<(String, Vec<(&'static str, u64)>)> = Vec::new();
            self.handle.block_on(async {
                let mut cursor = if sample_size > 0 {
                    collection
                        .aggregate([doc! {"$sample": {"size": sample_size.cast_signed()}}])
                        .await
                } else {
                    collection.find(doc! {}).await
                }
                .map_err(|e| driver(&format!("reading {name}"), &e))?;
                while let Some(document) = cursor.next().await {
                    let document = document.map_err(|e| driver(&format!("reading {name}"), &e))?;
                    for (field, value) in &document {
                        let kind = type_name(value);
                        let slot = if let Some(at) = fields.iter_mut().position(|(f, _)| f == field)
                        {
                            at
                        } else {
                            fields.push((field.clone(), Vec::new()));
                            fields.len() - 1
                        };
                        let counts = &mut fields[slot].1;
                        match counts.iter_mut().find(|(k, _)| *k == kind) {
                            Some((_, n)) => *n += 1,
                            None => counts.push((kind, 1)),
                        }
                    }
                }
                Ok::<_, SingerError>(())
            })?;
            let properties = fields
                .iter()
                .map(|(field, counts)| (field.clone(), column_schema(counts)))
                .collect();
            entries.push(catalog_entry(&name, properties));
        }
        Ok(PyValue::Dict(vec![(
            "streams".into(),
            PyValue::List(entries),
        )]))
    }

    /// `--discover --discover_streams`: each collection's name.
    pub fn stream_names(&self) -> Result<PyValue, SingerError> {
        Ok(PyValue::List(
            self.collection_names(None)?
                .into_iter()
                .map(|name| {
                    PyValue::Dict(vec![
                        ("stream".into(), PyValue::Str(name.clone())),
                        ("tap_stream_id".into(), PyValue::Str(name)),
                    ])
                })
                .collect(),
        ))
    }

    /// `count_records`: the documents from the stream's bookmark (or the query's); 1 for a
    /// `LOG_BASED` stream, as the Python source answered.
    pub fn count(&self, stream: &PyValue, state: &PyValue) -> Result<u64, SingerError> {
        if stream.get("replication_method").and_then(PyValue::as_str) == Some("LOG_BASED") {
            return Ok(1);
        }
        let id = stream_id(stream)?;
        let filter = find_filter(stream, state)?;
        let collection = self.database.collection::<Document>(&id);
        self.handle
            .block_on(async { collection.count_documents(filter).await })
            .map_err(|e| driver(&format!("counting {id}"), &e))
    }

    /// `load_data(sample_data=True)`: the first 100 documents from the bookmark, as records.
    pub fn sample(&self, stream: &PyValue, state: &PyValue) -> Result<Vec<PyValue>, SingerError> {
        let id = stream_id(stream)?;
        let filter = find_filter(stream, state)?;
        let collection = self.database.collection::<Document>(&id);
        self.handle.block_on(async {
            let mut cursor = collection
                .find(filter)
                .limit(100)
                .await
                .map_err(|e| driver(&format!("reading {id}"), &e))?;
            let mut records = Vec::new();
            while let Some(document) = cursor.next().await {
                let document = document.map_err(|e| driver(&format!("reading {id}"), &e))?;
                // pandas wrote the Decimals of a frame as format(d, 'f') text.
                records.push(fixed_decimals(record(&document, &id)?));
            }
            Ok(records)
        })
    }

    fn destination_name(&self, stream: &PyValue) -> String {
        let name = stream
            .get("stream")
            .and_then(PyValue::as_str)
            .unwrap_or_default()
            .to_string();
        if self.with_database {
            format!("{}_{name}", self.database_name)
        } else {
            name
        }
    }

    /// `do_sync`: the selected streams, those without state first (the one syncing
    /// first of all), each as `sync_stream` writes it.
    pub fn sync(
        &self,
        catalog: &PyValue,
        state: Option<&PyValue>,
        out: &mut dyn Write,
        log: Log<'_>,
    ) -> Result<Vec<(String, u64)>, SingerError> {
        let mut state = state.cloned().unwrap_or(PyValue::Dict(Vec::new()));
        if !matches!(state, PyValue::Dict(_)) {
            state = PyValue::Dict(Vec::new());
        }
        let streams: Vec<&PyValue> = catalog
            .get("streams")
            .and_then(PyValue::as_list)
            .unwrap_or_default()
            .iter()
            .filter(|s| {
                root_metadata(s).and_then(|m| m.get("selected")) == Some(&PyValue::Bool(true))
            })
            .collect();
        let has_state = |s: &&PyValue| {
            stream_id(s)
                .ok()
                .and_then(|id| state.get("bookmarks").and_then(|b| b.get(&id)).cloned())
                .is_some_and(|b| b.truthy())
        };
        let mut ordered: Vec<&PyValue> =
            streams.iter().copied().filter(|s| !has_state(s)).collect();
        ordered.extend(streams.iter().copied().filter(|s| has_state(s)));
        if let Some(current) = state.get("currently_syncing").and_then(PyValue::as_str) {
            let current = current.to_string();
            let (first, rest): (Vec<&PyValue>, Vec<&PyValue>) = ordered
                .into_iter()
                .partition(|s| stream_id(s).is_ok_and(|id| id == current));
            ordered = first.into_iter().chain(rest).collect();
        }
        let mut counts = Vec::new();
        for stream in ordered {
            let written = self.sync_stream(stream, &mut state, out, log)?;
            counts.push((stream_id(stream)?, written));
        }
        Ok(counts)
    }

    fn sync_stream(
        &self,
        stream: &PyValue,
        state: &mut PyValue,
        out: &mut dyn Write,
        log: Log<'_>,
    ) -> Result<u64, SingerError> {
        let id = stream_id(stream)?;
        let method = stream
            .get("replication_method")
            .and_then(PyValue::as_str)
            .unwrap_or("FULL_TABLE")
            .to_string();
        let projection = projection(stream)?;
        clear_state_on_replication_change(stream, &id, &method, state);
        state.set("currently_syncing", PyValue::Str(id.clone()));
        write_line(out, &state_message(state))?;
        write_line(out, &self.schema_message(stream))?;
        let written = match method.as_str() {
            "FULL_TABLE" => self.full_table(stream, &id, state, projection.as_ref(), out, log)?,
            "INCREMENTAL" => self.incremental(stream, &id, state, projection.as_ref(), out, log)?,
            "LOG_BASED" => self.log_based(stream, &id, state, projection.as_ref(), out, log)?,
            other => {
                return Err(invalid(format!(
                    "only FULL_TABLE, LOG_BASED, and INCREMENTAL replication methods are \
                     supported (you passed {other})"
                )));
            }
        };
        state.set("currently_syncing", PyValue::Null);
        write_line(out, &state_message(state))?;
        Ok(written)
    }

    /// `write_schema_message`: the stream's schema as the catalog has it. A `LOG_BASED`
    /// stream's records also say when their document was deleted (`_mage_deleted_at`), and
    /// are keyed by `_id` unless the catalog names keys: a change replaces its document.
    fn schema_message(&self, stream: &PyValue) -> PyValue {
        let log_based =
            stream.get("replication_method").and_then(PyValue::as_str) == Some("LOG_BASED");
        let mut schema = stream.get("schema").map_or(PyValue::Null, |s| {
            mage_singer::source::normalize_schema(s).unwrap_or_else(|_| s.clone())
        });
        if log_based && let Some(PyValue::Dict(properties)) = schema.get("properties").cloned() {
            let mut properties = properties;
            if !properties.iter().any(|(k, _)| k == DELETED_COLUMN) {
                properties.push((
                    DELETED_COLUMN.into(),
                    PyValue::Dict(vec![
                        (
                            "type".into(),
                            PyValue::List(vec![
                                PyValue::Str("null".into()),
                                PyValue::Str("string".into()),
                            ]),
                        ),
                        ("format".into(), PyValue::Str("date-time".into())),
                    ]),
                ));
            }
            schema.set("properties", PyValue::Dict(properties));
        }
        let mut keys = stream
            .get("key_properties")
            .cloned()
            .unwrap_or_else(|| PyValue::List(vec![PyValue::Str("_id".into())]));
        if log_based && !keys.truthy() {
            keys = PyValue::List(vec![PyValue::Str("_id".into())]);
        }
        let mut fields = vec![
            ("type".to_string(), PyValue::Str("SCHEMA".into())),
            ("stream".into(), PyValue::Str(self.destination_name(stream))),
            ("schema".into(), schema),
            ("key_properties".into(), keys.clone()),
        ];
        if log_based
            && !stream
                .get("unique_constraints")
                .is_some_and(PyValue::truthy)
        {
            fields.push(("unique_constraints".into(), keys));
            fields.push((
                "unique_conflict_method".into(),
                PyValue::Str("UPDATE".into()),
            ));
        }
        if let Some(bookmarks) = stream.get("bookmark_properties").filter(|b| b.truthy()) {
            fields.push(("bookmark_properties".into(), bookmarks.clone()));
        }
        if let Some(check) = stream
            .get("disable_column_type_check")
            .filter(|c| !c.is_null())
        {
            fields.push(("disable_column_type_check".into(), check.clone()));
        }
        for key in [
            "partition_keys",
            "replication_method",
            "unique_conflict_method",
            "unique_constraints",
        ] {
            if let Some(value) = stream.get(key).filter(|v| v.truthy()) {
                fields.push((key.into(), value.clone()));
            }
        }
        PyValue::Dict(fields)
    }

    fn activate(&self, stream: &PyValue, version: i64) -> PyValue {
        PyValue::Dict(vec![
            ("type".into(), PyValue::Str("ACTIVATE_VERSION".into())),
            ("stream".into(), PyValue::Str(self.destination_name(stream))),
            ("version".into(), PyValue::Int(version.to_string())),
        ])
    }

    /// `full_table.sync_collection`.
    fn full_table(
        &self,
        stream: &PyValue,
        id: &str,
        state: &mut PyValue,
        projection: Option<&Document>,
        out: &mut dyn Write,
        log: Log<'_>,
    ) -> Result<u64, SingerError> {
        log(
            "INFO",
            &format!("Starting full table sync for {id}"),
            PyValue::Dict(Vec::new()),
        );
        let collection = self.database.collection::<Document>(id);
        let first_run = bookmark(state, id, "version").is_none();
        let interrupted = bookmark(state, id, "last_id_fetched").is_some();
        let version = match bookmark(state, id, "version").filter(|_| interrupted) {
            Some(PyValue::Int(digits)) => digits.parse().unwrap_or_else(|_| now_ms()),
            _ => now_ms(),
        };
        write_bookmark(state, id, "version", PyValue::Int(version.to_string()));
        write_line(out, &state_message(state))?;
        let activate = self.activate(stream, version);
        if first_run {
            write_line(out, &activate)?;
        }
        let max_id = match (
            bookmark(state, id, "max_id_value"),
            bookmark(state, id, "max_id_type"),
        ) {
            (Some(value), Some(kind)) if value.truthy() => Some(string_to_bson(
                &value.py_str_any(),
                kind.as_str().unwrap_or_default(),
            )?),
            _ => self
                .handle
                .block_on(async { collection.find_one(doc! {}).sort(doc! {"_id": -1}).await })
                .map_err(|e| driver(&format!("reading {id}"), &e))?
                .and_then(|d| d.get("_id").cloned()),
        };
        let last_fetched = match (
            bookmark(state, id, "last_id_fetched"),
            bookmark(state, id, "last_id_fetched_type"),
        ) {
            (Some(value), Some(kind)) if value.truthy() => Some(string_to_bson(
                &value.py_str_any(),
                kind.as_str().unwrap_or_default(),
            )?),
            _ => None,
        };
        if let Some(max) = &max_id
            && bson_truthy(max)
        {
            let (text, kind) = bson_to_string(max)?;
            write_bookmark(state, id, "max_id_value", PyValue::Str(text));
            write_bookmark(state, id, "max_id_type", PyValue::Str(kind.into()));
        }
        let upper = max_id.clone().unwrap_or(Bson::Null);
        let time_extracted = now_text();
        let mut written = 0u64;
        let policy = mage_singer::RetryPolicy::from_env();
        // The last _id written in this run: a read that failed on the way continues after it.
        let mut after: Option<Bson> = None;
        let mut failures = 0u32;
        let mut log = log;
        self.handle.block_on(async {
            loop {
                let mut range = doc! {"$lte": upper.clone()};
                match (&after, &last_fetched) {
                    (Some(after), _) => {
                        range.insert("$gt", after.clone());
                    }
                    (None, Some(last)) => {
                        range.insert("$gte", last.clone());
                    }
                    (None, None) => {}
                }
                let mut find = collection.find(doc! {"_id": range}).sort(doc! {"_id": 1});
                if let Some(projection) = projection {
                    find = find.projection(projection.clone());
                }
                let failure = match find.await {
                    Err(error) => error,
                    Ok(mut cursor) => {
                        let mut failed = None;
                        while let Some(next) = cursor.next().await {
                            let document = match next {
                                Ok(document) => document,
                                Err(error) => {
                                    failed = Some(error);
                                    break;
                                }
                            };
                            failures = 0;
                            written += 1;
                            write_line(
                                out,
                                &self.record_message(
                                    stream,
                                    &document,
                                    version,
                                    &time_extracted,
                                )?,
                            )?;
                            if let Some(key) = document.get("_id") {
                                let (text, kind) = bson_to_string(key)?;
                                write_bookmark(state, id, "last_id_fetched", PyValue::Str(text));
                                write_bookmark(
                                    state,
                                    id,
                                    "last_id_fetched_type",
                                    PyValue::Str(kind.into()),
                                );
                                after = Some(key.clone());
                            }
                            if written.is_multiple_of(STATE_EVERY) {
                                write_line(out, &state_message(state))?;
                            }
                        }
                        match failed {
                            None => return Ok::<_, SingerError>(()),
                            Some(error) => error,
                        }
                    }
                };
                failures += 1;
                match again(&policy, failures, &failure, id, &mut log) {
                    Some(wait) => tokio::time::sleep(wait).await,
                    None => return Err(driver(&format!("reading {id}"), &failure)),
                }
            }
        })?;
        for key in [
            "max_id_value",
            "max_id_type",
            "last_id_fetched",
            "last_id_fetched_type",
        ] {
            clear_bookmark(state, id, key);
        }
        write_bookmark(
            state,
            id,
            "initial_full_table_complete",
            PyValue::Bool(true),
        );
        write_line(out, &activate)?;
        log(
            "INFO",
            &format!("Synced {written} records for {id}"),
            PyValue::Dict(Vec::new()),
        );
        Ok(written)
    }

    /// `incremental.sync_collection`.
    fn incremental(
        &self,
        stream: &PyValue,
        id: &str,
        state: &mut PyValue,
        projection: Option<&Document>,
        out: &mut dyn Write,
        log: Log<'_>,
    ) -> Result<u64, SingerError> {
        log(
            "INFO",
            &format!("Starting incremental sync for {id}"),
            PyValue::Dict(Vec::new()),
        );
        let collection = self.database.collection::<Document>(id);
        let first_run = bookmark(state, id, "version").is_none();
        let version = match bookmark(state, id, "version").filter(|_| !first_run) {
            Some(PyValue::Int(digits)) => digits.parse().unwrap_or_else(|_| now_ms()),
            _ => now_ms(),
        };
        write_bookmark(state, id, "version", PyValue::Int(version.to_string()));
        let activate = self.activate(stream, version);
        if first_run {
            write_line(out, &activate)?;
        }
        let key = replication_key(stream).ok_or_else(|| {
            invalid(format!(
                "Stream {id}: INCREMENTAL replication needs a replication key."
            ))
        })?;
        write_line(out, &state_message(state))?;
        let filter = find_filter(stream, state)?;
        let time_extracted = now_text();
        let mut written = 0u64;
        let policy = mage_singer::RetryPolicy::from_env();
        // The last replication key value written in this run, and the _ids written with it:
        // a read that failed on the way continues from that value, without those documents.
        let mut resume: Option<(Bson, std::collections::HashSet<String>)> = None;
        let mut failures = 0u32;
        let mut log = log;
        self.handle.block_on(async {
            loop {
                let query = match &resume {
                    Some((value, _)) => doc! {key.as_str(): {"$gte": value.clone()}},
                    None => filter.clone(),
                };
                let mut find = collection.find(query).sort(doc! {key.as_str(): 1});
                if let Some(projection) = projection {
                    find = find.projection(projection.clone());
                }
                let failure = match find.await {
                    Err(error) => error,
                    Ok(mut cursor) => {
                        let mut failed = None;
                        while let Some(next) = cursor.next().await {
                            let document = match next {
                                Ok(document) => document,
                                Err(error) => {
                                    failed = Some(error);
                                    break;
                                }
                            };
                            failures = 0;
                            let value = document.get(&key).cloned();
                            let document_id = document
                                .get("_id")
                                .map(std::string::ToString::to_string)
                                .unwrap_or_default();
                            if let (Some((last, seen)), Some(value)) = (&resume, &value)
                                && last == value
                                && seen.contains(&document_id)
                            {
                                continue;
                            }
                            write_line(
                                out,
                                &self.record_message(
                                    stream,
                                    &document,
                                    version,
                                    &time_extracted,
                                )?,
                            )?;
                            written += 1;
                            if let Some(value) = value {
                                match &mut resume {
                                    Some((last, seen)) if *last == value => {
                                        seen.insert(document_id);
                                    }
                                    _ => {
                                        resume = Some((
                                            value.clone(),
                                            std::collections::HashSet::from([document_id]),
                                        ));
                                    }
                                }
                                if bson_truthy(&value) {
                                    let (text, kind) = bson_to_string(&value)?;
                                    write_bookmark(
                                        state,
                                        id,
                                        "replication_key_value",
                                        PyValue::Str(text),
                                    );
                                    write_bookmark(
                                        state,
                                        id,
                                        "replication_key_type",
                                        PyValue::Str(kind.into()),
                                    );
                                }
                            }
                            if written.is_multiple_of(STATE_EVERY) {
                                write_line(out, &state_message(state))?;
                            }
                        }
                        match failed {
                            None => return Ok::<_, SingerError>(()),
                            Some(error) => error,
                        }
                    }
                };
                failures += 1;
                match again(&policy, failures, &failure, id, &mut log) {
                    Some(wait) => tokio::time::sleep(wait).await,
                    None => return Err(driver(&format!("reading {id}"), &failure)),
                }
            }
        })?;
        write_line(out, &activate)?;
        log(
            "INFO",
            &format!("Synced {written} records for {id}"),
            PyValue::Dict(Vec::new()),
        );
        Ok(written)
    }

    /// `LOG_BASED`: the collection's changes from its change stream. The first run takes the
    /// stream's position, copies the collection (`FULL_TABLE`, with its versions), and keeps
    /// the position; each later run reads the changes after it until it has caught up, and
    /// keeps the new one. Inserts, updates (their whole document now) and replacements are
    /// records; a delete is `{_id, _mage_deleted_at}`.
    fn log_based(
        &self,
        stream: &PyValue,
        id: &str,
        state: &mut PyValue,
        projection: Option<&Document>,
        out: &mut dyn Write,
        log: Log<'_>,
    ) -> Result<u64, SingerError> {
        use mongodb::change_stream::event::{ChangeStreamEvent, OperationType, ResumeToken};
        use mongodb::options::FullDocumentType;

        let collection = self.database.collection::<Document>(id);
        let saved = bookmark(state, id, TOKEN).filter(PyValue::truthy);
        let complete =
            bookmark(state, id, "initial_full_table_complete") == Some(PyValue::Bool(true));
        if saved.is_none() || !complete {
            // The position before the copy, kept before it starts: the changes made while it
            // runs come next time, and a copy cut short continues from the same position.
            if saved.is_none() {
                let token = self.handle.block_on(async {
                    let stream = collection
                        .watch()
                        .await
                        .map_err(|e| change_stream_error(id, e))?;
                    Ok::<_, SingerError>(stream.resume_token())
                })?;
                if let Some(token) = token {
                    write_bookmark(state, id, TOKEN, token_text(&token)?);
                }
            }
            return self.full_table(stream, id, state, projection, out, log);
        }
        let token: ResumeToken = mongodb::bson::deserialize_from_bson(Bson::Document(
            doc! {"_data": saved.and_then(|s| s.as_str().map(str::to_string)).unwrap_or_default()},
        ))
        .map_err(|e| {
            invalid(format!(
                "Stream {id}: the saved change position is not one: {e}"
            ))
        })?;
        let version = match bookmark(state, id, "version") {
            Some(PyValue::Int(digits)) => digits.parse().unwrap_or_else(|_| now_ms()),
            _ => now_ms(),
        };
        let time_extracted = now_text();
        log(
            "INFO",
            &format!("Reading the changes of {id}"),
            PyValue::Dict(Vec::new()),
        );
        let mut written = 0u64;
        self.handle.block_on(async {
            let mut changes = collection
                .watch()
                .resume_after(token)
                .full_document(FullDocumentType::UpdateLookup)
                .max_await_time(Duration::from_millis(500))
                .await
                .map_err(|e| change_stream_error(id, e))?;
            loop {
                let event: Option<ChangeStreamEvent<Document>> = changes
                    .next_if_any()
                    .await
                    .map_err(|e| change_stream_error(id, e))?;
                let Some(event) = event else {
                    // Caught up: what is left comes next run.
                    break;
                };
                let document = match event.operation_type {
                    OperationType::Insert | OperationType::Replace | OperationType::Update => {
                        match event.full_document {
                            Some(mut document) => {
                                document.insert(DELETED_COLUMN, Bson::Null);
                                Some(document)
                            }
                            // Updated, then deleted before the lookup: its delete comes too.
                            None => None,
                        }
                    }
                    OperationType::Delete => {
                        let key = event
                            .document_key
                            .as_ref()
                            .and_then(|k| k.get("_id").cloned())
                            .unwrap_or(Bson::Null);
                        let at = event.wall_time.unwrap_or_else(DateTime::now);
                        Some(doc! {"_id": key, DELETED_COLUMN: at})
                    }
                    OperationType::Drop
                    | OperationType::Rename
                    | OperationType::DropDatabase
                    | OperationType::Invalidate => {
                        // The stream ends: the next run copies the collection again.
                        clear_bookmark(state, id, TOKEN);
                        clear_bookmark(state, id, "initial_full_table_complete");
                        log(
                            "WARNING",
                            &format!(
                                "Stream {id}: the collection was dropped or renamed; the next \
                                 sync copies it again."
                            ),
                            PyValue::Dict(Vec::new()),
                        );
                        break;
                    }
                    _ => None,
                };
                if let Some(document) = document {
                    written += 1;
                    write_line(
                        out,
                        &self.record_message(stream, &document, version, &time_extracted)?,
                    )?;
                }
                write_bookmark(state, id, TOKEN, token_text(&event.id)?);
                if written > 0 && written.is_multiple_of(STATE_EVERY) {
                    write_line(out, &state_message(state))?;
                }
            }
            if let Some(token) = changes.resume_token()
                && bookmark(state, id, "initial_full_table_complete") == Some(PyValue::Bool(true))
            {
                write_bookmark(state, id, TOKEN, token_text(&token)?);
            }
            Ok::<_, SingerError>(())
        })?;
        log(
            "INFO",
            &format!("Synced {written} changes for {id}"),
            PyValue::Dict(Vec::new()),
        );
        Ok(written)
    }

    fn record_message(
        &self,
        stream: &PyValue,
        document: &Document,
        version: i64,
        time_extracted: &str,
    ) -> Result<PyValue, SingerError> {
        let id = stream_id(stream)?;
        Ok(PyValue::Dict(vec![
            ("type".into(), PyValue::Str("RECORD".into())),
            ("stream".into(), PyValue::Str(self.destination_name(stream))),
            ("record".into(), record(document, &id)?),
            ("version".into(), PyValue::Int(version.to_string())),
            (
                "time_extracted".into(),
                PyValue::Str(time_extracted.to_string()),
            ),
        ]))
    }
}

fn write_line(out: &mut dyn Write, message: &PyValue) -> Result<(), SingerError> {
    let mut text = message.dumps();
    text.push('\n');
    out.write_all(text.as_bytes())
        .map_err(|e| invalid(format!("writing the output: {e}")))
}

fn state_message(state: &PyValue) -> PyValue {
    PyValue::Dict(vec![
        ("type".into(), PyValue::Str("STATE".into())),
        ("value".into(), state.clone()),
    ])
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

fn now_text() -> String {
    let micros = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX));
    micros_text(micros).unwrap_or_default()
}

/// Microseconds since 1970 as singer's `strftime`: `YYYY-MM-DDTHH:MM:SS.ffffffZ`; None
/// outside Python's years.
fn micros_text(micros: i64) -> Option<String> {
    let days = micros.div_euclid(86_400_000_000);
    let rest = micros.rem_euclid(86_400_000_000);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    if !(1..=9999).contains(&year) {
        return None;
    }
    let seconds = rest / 1_000_000;
    Some(format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:06}Z",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60,
        rest % 1_000_000
    ))
}

fn stream_id(stream: &PyValue) -> Result<String, SingerError> {
    stream
        .get("tap_stream_id")
        .and_then(PyValue::as_str)
        .map(str::to_string)
        .ok_or_else(|| invalid("A catalog stream has no tap_stream_id.".into()))
}

fn root_metadata(stream: &PyValue) -> Option<&PyValue> {
    stream
        .get("metadata")
        .and_then(PyValue::as_list)?
        .iter()
        .find(|m| {
            m.get("breadcrumb")
                .and_then(PyValue::as_list)
                .is_some_and(<[PyValue]>::is_empty)
        })
        .and_then(|m| m.get("metadata"))
}

/// The replication key: `bookmark_properties`' first, else the catalog's `replication_key`.
fn replication_key(stream: &PyValue) -> Option<String> {
    match stream.get("bookmark_properties") {
        Some(PyValue::List(keys)) if !keys.is_empty() => keys[0].as_str().map(str::to_string),
        Some(PyValue::Str(key)) if !key.is_empty() => Some(key.clone()),
        _ => stream
            .get("replication_key")
            .and_then(PyValue::as_str)
            .filter(|k| !k.is_empty())
            .map(str::to_string),
    }
}

/// The key as MageML's sync wrote it into the metadata: a list of the bookmark properties
/// (INCREMENTAL), else an empty list.
fn metadata_replication_key(stream: &PyValue, method: &str) -> PyValue {
    if method != "INCREMENTAL" {
        return PyValue::List(Vec::new());
    }
    match replication_key(stream) {
        Some(key) => PyValue::List(vec![PyValue::Str(key)]),
        None => PyValue::List(Vec::new()),
    }
}

fn bookmark(state: &PyValue, id: &str, key: &str) -> Option<PyValue> {
    state.get("bookmarks")?.get(id)?.get(key).cloned()
}

fn stream_bookmarks<'a>(state: &'a mut PyValue, id: &str) -> &'a mut Vec<(String, PyValue)> {
    if !matches!(state.get("bookmarks"), Some(PyValue::Dict(_))) {
        state.set("bookmarks", PyValue::Dict(Vec::new()));
    }
    let PyValue::Dict(pairs) = state else {
        unreachable!("a state is a dict")
    };
    let bookmarks = &mut pairs
        .iter_mut()
        .find(|(k, _)| k == "bookmarks")
        .expect("set")
        .1;
    if !matches!(bookmarks.get(id), Some(PyValue::Dict(_))) {
        bookmarks.set(id, PyValue::Dict(Vec::new()));
    }
    let PyValue::Dict(streams) = bookmarks else {
        unreachable!("bookmarks are a dict")
    };
    match &mut streams.iter_mut().find(|(k, _)| k == id).expect("set").1 {
        PyValue::Dict(fields) => fields,
        _ => unreachable!("a stream's bookmarks are a dict"),
    }
}

fn write_bookmark(state: &mut PyValue, id: &str, key: &str, value: PyValue) {
    let fields = stream_bookmarks(state, id);
    match fields.iter_mut().find(|(k, _)| k == key) {
        Some(slot) => slot.1 = value,
        None => fields.push((key.to_string(), value)),
    }
}

fn clear_bookmark(state: &mut PyValue, id: &str, key: &str) {
    stream_bookmarks(state, id).retain(|(k, _)| k != key);
}

/// `clear_state_on_replication_change`, with the metadata MageML's sync sets.
fn clear_state_on_replication_change(
    stream: &PyValue,
    id: &str,
    method: &str,
    state: &mut PyValue,
) {
    let last_method = bookmark(state, id, "last_replication_method");
    if last_method
        .as_ref()
        .is_some_and(|m| !m.is_null() && m.as_str() != Some(method))
    {
        stream_bookmarks(state, id).clear();
    }
    if method == "INCREMENTAL" {
        let current = metadata_replication_key(stream, method);
        let last = bookmark(state, id, "replication_key_name");
        if last
            .as_ref()
            .is_some_and(|l| !l.is_null() && l.dumps() != current.dumps())
        {
            stream_bookmarks(state, id).clear();
        }
        write_bookmark(state, id, "replication_key_name", current);
    }
    write_bookmark(
        state,
        id,
        "last_replication_method",
        PyValue::Str(method.into()),
    );
}

/// `build_find_filter`: from the bookmark's `replication_key_value`, `$gte`.
fn find_filter(stream: &PyValue, state: &PyValue) -> Result<Document, SingerError> {
    let id = stream_id(stream)?;
    let Some(value) = bookmark(state, &id, "replication_key_value").filter(PyValue::truthy) else {
        return Ok(Document::new());
    };
    let kind = bookmark(state, &id, "replication_key_type")
        .and_then(|k| k.as_str().map(str::to_string))
        .unwrap_or_default();
    let key = replication_key(stream).unwrap_or_default();
    let mut filter = Document::new();
    filter.insert(
        key,
        doc! {"$gte": string_to_bson(&value.py_str_any(), &kind)?},
    );
    Ok(filter)
}

/// `load_stream_projection`.
fn projection(stream: &PyValue) -> Result<Option<Document>, SingerError> {
    let Some(text) = root_metadata(stream)
        .and_then(|m| m.get("tap-mongodb.projection"))
        .and_then(PyValue::as_str)
        .filter(|t| !t.is_empty() && *t != "\"\"")
    else {
        return Ok(None);
    };
    let id = stream_id(stream)?;
    let value: serde_json::Value = serde_json::from_str(text).map_err(|_| {
        invalid(format!(
            "The projection: {text} for stream {id} is not valid json"
        ))
    })?;
    let Bson::Document(document) = json_to_bson(&value) else {
        return Err(invalid(format!(
            "The projection: {text} for stream {id} is not valid json"
        )));
    };
    if matches!(document.get("_id"), Some(Bson::Int32(0) | Bson::Int64(0))) {
        return Err(invalid(format!(
            "Projection blacklists key property id for collection {id}"
        )));
    }
    Ok(Some(document))
}

/// A JSON value as pymongo would send it (a projection).
fn json_to_bson(value: &serde_json::Value) -> Bson {
    match value {
        serde_json::Value::Null => Bson::Null,
        serde_json::Value::Bool(b) => Bson::Boolean(*b),
        serde_json::Value::Number(n) => match n.as_i64() {
            Some(i) => i32::try_from(i).map_or(Bson::Int64(i), Bson::Int32),
            None => Bson::Double(n.as_f64().unwrap_or(0.0)),
        },
        serde_json::Value::String(s) => Bson::String(s.clone()),
        serde_json::Value::Array(items) => Bson::Array(items.iter().map(json_to_bson).collect()),
        serde_json::Value::Object(fields) => Bson::Document(
            fields
                .iter()
                .map(|(k, v)| (k.clone(), json_to_bson(v)))
                .collect(),
        ),
    }
}

/// Python's falsiness of a value pymongo read.
fn bson_truthy(value: &Bson) -> bool {
    match value {
        Bson::Null | Bson::Undefined => false,
        Bson::Boolean(b) => *b,
        Bson::Int32(n) => *n != 0,
        Bson::Int64(n) => *n != 0,
        Bson::Double(f) => *f != 0.0,
        Bson::String(s) => !s.is_empty(),
        Bson::Array(items) => !items.is_empty(),
        Bson::Document(d) => !d.is_empty(),
        Bson::Binary(b) => !b.bytes.is_empty(),
        _ => true,
    }
}

/// A resume token as its `_data` text.
fn token_text(token: &mongodb::change_stream::event::ResumeToken) -> Result<PyValue, SingerError> {
    let value = mongodb::bson::serialize_to_bson(token)
        .map_err(|e| invalid(format!("keeping the change position: {e}")))?;
    match value {
        Bson::Document(d) => Ok(PyValue::Str(
            d.get_str("_data").unwrap_or_default().to_string(),
        )),
        other => Err(invalid(format!(
            "a change position that is not a document: {other}"
        ))),
    }
}

/// A change stream that cannot open, with what it needs.
#[allow(
    clippy::needless_pass_by_value,
    reason = "used as map_err(|e| change_stream_error(id, e))"
)]
fn change_stream_error(id: &str, e: mongodb::error::Error) -> SingerError {
    let text = e.to_string();
    if text.contains("replica set") || text.contains("$changeStream") {
        invalid(format!(
            "Stream {id}: LOG_BASED reads the collection's change stream, which needs a replica \
             set or a sharded cluster: {text}"
        ))
    } else {
        driver(&format!("reading the changes of {id}"), &e)
    }
}

/// `class_to_string`: a key's text and the name of its Python type.
fn bson_to_string(value: &Bson) -> Result<(String, &'static str), SingerError> {
    Ok(match value {
        Bson::ObjectId(oid) => (oid.to_hex(), "ObjectId"),
        Bson::Int32(n) => (n.to_string(), "int"),
        Bson::Int64(n) => (n.to_string(), "Int64"),
        Bson::Double(f) => (PyValue::Float(*f).py_str_any(), "float"),
        Bson::String(s) => (s.clone(), "str"),
        Bson::DateTime(at) => (
            micros_text(at.timestamp_millis() * 1000)
                .ok_or_else(|| invalid(format!("{at} is outside the years Python reads")))?,
            "datetime",
        ),
        Bson::Timestamp(ts) => (format!("{}.{}", ts.time, ts.increment), "Timestamp"),
        // singer-io tap-mongodb's UUID and bytes keys; MageML's pymongo read both as Binary,
        // which failed (SINGER_GAPS D2).
        Bson::Binary(binary) if binary.subtype == BinarySubtype::Uuid => {
            let uuid = <[u8; 16]>::try_from(binary.bytes.as_slice())
                .map(mongodb::bson::Uuid::from_bytes)
                .map_err(|_| invalid("A UUID key is not 16 bytes.".into()))?;
            (uuid.to_string(), "UUID")
        }
        Bson::Binary(binary) if binary.subtype == BinarySubtype::Generic => (
            base64::engine::general_purpose::STANDARD.encode(&binary.bytes),
            "bytes",
        ),
        other => {
            return Err(invalid(format!(
                "{} is not a supported replication key type",
                python_type(other)
            )));
        }
    })
}

/// The Python class pymongo made of a value, as error messages named it.
fn python_type(value: &Bson) -> &'static str {
    match value {
        Bson::Binary(_) => "Binary",
        Bson::Decimal128(_) => "Decimal128",
        Bson::Boolean(_) => "bool",
        Bson::Document(_) => "dict",
        Bson::Array(_) => "list",
        Bson::Null => "NoneType",
        Bson::RegularExpression(_) => "Regex",
        Bson::JavaScriptCode(_) | Bson::JavaScriptCodeWithScope(_) => "Code",
        _ => "object",
    }
}

/// `string_to_class`: a bookmark's text as the value to compare with.
fn string_to_bson(text: &str, kind: &str) -> Result<Bson, SingerError> {
    let refuse = || invalid(format!("{kind} is not a supported replication key type"));
    let bad = |e: String| invalid(format!("The bookmark {text:?} is not a {kind}: {e}"));
    Ok(match kind {
        "datetime" => {
            let written = mage_singer::datelike::written(text).map_err(|e| bad(e.to_string()))?;
            Bson::DateTime(utc_text_to_datetime(&written).ok_or_else(|| bad("a date".into()))?)
        }
        "int" => {
            let n: i64 = text
                .trim()
                .parse()
                .map_err(|e: std::num::ParseIntError| bad(e.to_string()))?;
            match i32::try_from(n) {
                Ok(small) => Bson::Int32(small),
                Err(_) => Bson::Int64(n),
            }
        }
        "Int64" => Bson::Int64(
            text.trim()
                .parse()
                .map_err(|e: std::num::ParseIntError| bad(e.to_string()))?,
        ),
        "float" => Bson::Double(
            text.trim()
                .parse()
                .map_err(|e: std::num::ParseFloatError| bad(e.to_string()))?,
        ),
        "ObjectId" => Bson::ObjectId(ObjectId::parse_str(text).map_err(|e| bad(e.to_string()))?),
        "Timestamp" => {
            let (time, increment) = text
                .split_once('.')
                .ok_or_else(|| bad("time.increment".into()))?;
            Bson::Timestamp(Timestamp {
                time: time
                    .parse()
                    .map_err(|e: std::num::ParseIntError| bad(e.to_string()))?,
                increment: increment
                    .parse()
                    .map_err(|e: std::num::ParseIntError| bad(e.to_string()))?,
            })
        }
        "bytes" => Bson::Binary(Binary {
            subtype: BinarySubtype::Generic,
            bytes: base64::engine::general_purpose::STANDARD
                .decode(text)
                .map_err(|e| bad(e.to_string()))?,
        }),
        "str" => Bson::String(text.to_string()),
        "UUID" => Bson::Binary(Binary {
            subtype: BinarySubtype::Uuid,
            bytes: mongodb::bson::Uuid::parse_str(text.trim())
                .map_err(|e| bad(e.to_string()))?
                .bytes()
                .to_vec(),
        }),
        _ => return Err(refuse()),
    })
}

/// `YYYY-MM-DD HH:MM:SS.ffffff` (UTC) as a BSON date, to the millisecond (pymongo cut the
/// rest).
fn utc_text_to_datetime(written: &str) -> Option<DateTime> {
    let number = |range: std::ops::Range<usize>| written.get(range)?.parse::<i64>().ok();
    let (year, month, day) = (number(0..4)?, number(5..7)?, number(8..10)?);
    let (hour, minute, second, micro) = (
        number(11..13)?,
        number(14..16)?,
        number(17..19)?,
        number(20..26)?,
    );
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(DateTime::from_millis(
        (days * 86_400 + hour * 3_600 + minute * 60 + second) * 1_000 + micro / 1_000,
    ))
}

/// `schema.type_name`: the name discovery counts a value's type by.
fn type_name(value: &Bson) -> &'static str {
    match value {
        Bson::Null | Bson::Undefined => "null",
        Bson::Boolean(_) => "boolean",
        Bson::Int64(_) => "biginteger",
        Bson::Int32(_) => "integer",
        Bson::Double(_) | Bson::Decimal128(_) => "float",
        Bson::String(_) => "string",
        Bson::ObjectId(_) => "oid",
        Bson::DateTime(_) => "date",
        Bson::Timestamp(_) => "timestamp",
        // pymongo reads {$ref, $id} documents as DBRef objects.
        Bson::Document(d) if is_dbref(d) => "string",
        Bson::Document(_) => "OBJECT",
        Bson::Array(_) => "ARRAY",
        _ => "string",
    }
}

/// `column_schema`: the JSON schema of a field from the types of its values.
fn column_schema(counts: &[(&'static str, u64)]) -> PyValue {
    let mut types: Vec<&str> = Vec::new();
    let mut datetime = false;
    for (name, _) in counts.iter().filter(|(n, _)| *n != "null") {
        if matches!(*name, "date" | "timestamp") {
            datetime = true;
        }
        let kind = match *name {
            "integer" | "biginteger" => "integer",
            "float" | "number" => "number",
            "boolean" => "boolean",
            "OBJECT" => "object",
            "ARRAY" => "array",
            _ => "string",
        };
        if !types.contains(&kind) {
            types.push(kind);
        }
    }
    if types.contains(&"integer") && types.contains(&"number") {
        types.retain(|t| *t != "integer");
    }
    let mut all = vec![PyValue::Str("null".into())];
    if types.is_empty() {
        all.push(PyValue::Str("string".into()));
    } else {
        all.extend(types.iter().map(|t| PyValue::Str((*t).into())));
    }
    let mut fields = vec![("type".to_string(), PyValue::List(all))];
    if datetime && types == ["string"] {
        fields.push(("format".into(), PyValue::Str("date-time".into())));
    }
    PyValue::Dict(fields)
}

/// `build_catalog_entry` for a collection.
fn catalog_entry(name: &str, properties: Vec<(String, PyValue)>) -> PyValue {
    let mut metadata = vec![PyValue::Dict(vec![
        ("breadcrumb".into(), PyValue::List(Vec::new())),
        (
            "metadata".into(),
            PyValue::Dict(vec![
                ("table-key-properties".into(), PyValue::List(Vec::new())),
                (
                    "forced-replication-method".into(),
                    PyValue::Str("FULL_TABLE".into()),
                ),
                ("valid-replication-keys".into(), PyValue::List(Vec::new())),
                ("inclusion".into(), PyValue::Str("available".into())),
                ("schema-name".into(), PyValue::Str(name.into())),
                ("selected".into(), PyValue::Bool(false)),
            ]),
        ),
    ])];
    for (field, _) in &properties {
        metadata.push(PyValue::Dict(vec![
            (
                "breadcrumb".into(),
                PyValue::List(vec![
                    PyValue::Str("properties".into()),
                    PyValue::Str(field.clone()),
                ]),
            ),
            (
                "metadata".into(),
                PyValue::Dict(vec![("inclusion".into(), PyValue::Str("available".into()))]),
            ),
        ]));
    }
    PyValue::Dict(vec![
        ("tap_stream_id".into(), PyValue::Str(name.into())),
        ("replication_key".into(), PyValue::Str(String::new())),
        (
            "replication_method".into(),
            PyValue::Str("FULL_TABLE".into()),
        ),
        ("key_properties".into(), PyValue::List(Vec::new())),
        (
            "schema".into(),
            mage_singer::source::normalize_schema(&PyValue::Dict(vec![
                ("properties".into(), PyValue::Dict(properties)),
                ("type".into(), PyValue::Str("object".into())),
            ]))
            .expect("a discovered schema is an object"),
        ),
        ("stream".into(), PyValue::Str(name.into())),
        ("metadata".into(), PyValue::List(metadata)),
        ("auto_add_new_fields".into(), PyValue::Bool(false)),
    ])
}

fn is_dbref(document: &Document) -> bool {
    matches!(document.get("$ref"), Some(Bson::String(_))) && document.contains_key("$id")
}

/// `row_to_singer_record`: a document's fields as the tap wrote them, `MinKey` and `MaxKey`
/// fields left out.
fn record(document: &Document, stream: &str) -> Result<PyValue, SingerError> {
    let mut fields = Vec::with_capacity(document.len());
    for (key, value) in document {
        if matches!(value, Bson::MinKey | Bson::MaxKey) {
            continue;
        }
        let converted = transform(value).map_err(|e| {
            invalid(format!(
                "Error syncing collection {stream}, object ID {} - {e} at [{key}]",
                document
                    .get("_id")
                    .map(|i| transform(i).map(|v| v.py_str_any()).unwrap_or_default())
                    .unwrap_or_default()
            ))
        })?;
        fields.push((key.clone(), converted));
    }
    Ok(PyValue::Dict(fields))
}

/// `transform_value`.
fn transform(value: &Bson) -> Result<PyValue, String> {
    Ok(match value {
        Bson::Null | Bson::Undefined => PyValue::Null,
        Bson::Boolean(b) => PyValue::Bool(*b),
        Bson::Int32(n) => PyValue::Int(n.to_string()),
        Bson::Int64(n) => PyValue::Int(n.to_string()),
        Bson::Double(f) => {
            if !f.is_finite() {
                return Err("Out of range float values are not JSON compliant".into());
            }
            PyValue::Float(*f)
        }
        Bson::String(s) | Bson::Symbol(s) => PyValue::Str(s.clone()),
        Bson::ObjectId(oid) => PyValue::Str(oid.to_hex()),
        Bson::DateTime(at) => PyValue::Str(
            micros_text(at.timestamp_millis() * 1000)
                .ok_or_else(|| format!("Found invalid datetime {at}"))?,
        ),
        Bson::Timestamp(ts) => {
            PyValue::Str(micros_text(i64::from(ts.time) * 1_000_000).unwrap_or_default())
        }
        Bson::Binary(binary) => {
            PyValue::Str(base64::engine::general_purpose::STANDARD.encode(&binary.bytes))
        }
        Bson::Decimal128(d) => PyValue::Decimal(decimal_text(&d.bytes())?),
        Bson::JavaScriptCode(code) => PyValue::Str(code.clone()),
        Bson::JavaScriptCodeWithScope(code) => PyValue::Dict(vec![
            ("value".into(), PyValue::Str(code.code.clone())),
            (
                "scope".into(),
                PyValue::Str(python_repr(&Bson::Document(code.scope.clone()))?),
            ),
        ]),
        Bson::RegularExpression(regex) => PyValue::Dict(vec![
            ("pattern".into(), PyValue::Str(regex.pattern.to_string())),
            (
                "flags".into(),
                PyValue::Int(regex_flags(regex.options.as_str()).to_string()),
            ),
        ]),
        Bson::Document(d) if is_dbref(d) => PyValue::Dict(vec![
            (
                "id".into(),
                PyValue::Str(python_str(d.get("$id").unwrap_or(&Bson::Null))?),
            ),
            (
                "collection".into(),
                PyValue::Str(d.get_str("$ref").unwrap_or_default().to_string()),
            ),
            (
                "database".into(),
                match d.get("$db") {
                    Some(Bson::String(db)) => PyValue::Str(db.clone()),
                    _ => PyValue::Null,
                },
            ),
        ]),
        Bson::Document(d) => PyValue::Dict(
            d.iter()
                .map(|(k, v)| transform(v).map(|v| (k.clone(), v)))
                .collect::<Result<_, _>>()?,
        ),
        Bson::Array(items) => PyValue::List(items.iter().map(transform).collect::<Result<_, _>>()?),
        Bson::MinKey | Bson::MaxKey | Bson::DbPointer(_) => {
            return Err(format!("{value} cannot be written as JSON"));
        }
    })
}

/// A regular expression's options as Python's `re` flags (pymongo's `Regex.flags`).
fn regex_flags(options: &str) -> u32 {
    options
        .chars()
        .map(|c| match c {
            'i' => 2,
            'l' => 4,
            'm' => 8,
            's' => 16,
            'u' => 32,
            'x' => 64,
            _ => 0,
        })
        .sum()
}

/// Python's `str(value)` of what pymongo read.
fn python_str(value: &Bson) -> Result<String, String> {
    Ok(match value {
        Bson::ObjectId(oid) => oid.to_hex(),
        Bson::String(s) => s.clone(),
        other => transform(other)?.py_str_any(),
    })
}

/// Python's `repr(value)` of what pymongo read (a code's scope).
fn python_repr(value: &Bson) -> Result<String, String> {
    Ok(match value {
        Bson::Document(d) => {
            let parts: Vec<String> = d
                .iter()
                .map(|(k, v)| {
                    python_repr(v).map(|v| format!("{}: {v}", PyValue::Str(k.clone()).py_repr()))
                })
                .collect::<Result<_, _>>()?;
            format!("{{{}}}", parts.join(", "))
        }
        Bson::Array(items) => {
            let parts: Vec<String> = items.iter().map(python_repr).collect::<Result<_, _>>()?;
            format!("[{}]", parts.join(", "))
        }
        Bson::ObjectId(oid) => format!("ObjectId('{}')", oid.to_hex()),
        Bson::Int64(n) => format!("Int64({n})"),
        other => transform(other)?.py_repr(),
    })
}

/// Decimals, at any depth, as `format(d, 'f')` text.
fn fixed_decimals(value: PyValue) -> PyValue {
    match value {
        PyValue::Decimal(text) => PyValue::Str(fixed(&text)),
        PyValue::List(items) => PyValue::List(items.into_iter().map(fixed_decimals).collect()),
        PyValue::Dict(fields) => PyValue::Dict(
            fields
                .into_iter()
                .map(|(k, v)| (k, fixed_decimals(v)))
                .collect(),
        ),
        other => other,
    }
}

/// Python's `str(Decimal)` text as `format(d, 'f')`: no exponent.
fn fixed(text: &str) -> String {
    let (negative, body) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (mantissa, exponent) = match body.split_once(['E', 'e']) {
        Some((m, e)) => (m, e.parse::<i64>().unwrap_or(0)),
        None => (body, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    let exponent = exponent - i64::try_from(fraction.len()).unwrap_or(i64::MAX);
    let out = if exponent >= 0 {
        format!(
            "{digits}{}",
            "0".repeat(usize::try_from(exponent).unwrap_or(0))
        )
    } else {
        let point = i64::try_from(digits.len()).unwrap_or(i64::MAX) + exponent;
        if let Ok(point) = usize::try_from(point)
            && point > 0
        {
            format!("{}.{}", &digits[..point], &digits[point..])
        } else {
            format!(
                "0.{}{digits}",
                "0".repeat(usize::try_from(-point).unwrap_or(0))
            )
        }
    };
    let out = match out.trim_start_matches('0') {
        "" => "0".to_string(),
        rest if rest.starts_with('.') => format!("0{rest}"),
        rest => rest.to_string(),
    };
    if negative { format!("-{out}") } else { out }
}

/// A Decimal128's exact decimal as Python's `str(Decimal)` writes it.
fn decimal_text(bytes: &[u8; 16]) -> Result<String, String> {
    let bits = u128::from_le_bytes(*bytes);
    let negative = bits >> 127 == 1;
    let combination = (bits >> 122) & 0x1f;
    if combination == 0x1f {
        return Err("Decimal128 NaN cannot be written as JSON".into());
    }
    if combination == 0x1e {
        return Err("Decimal128 Infinity cannot be written as JSON".into());
    }
    let (exponent, coefficient) = if (bits >> 125) & 0b11 == 0b11 {
        // The coefficient's high bits are implied (100); such values pass 34 digits: 0.
        (((bits >> 111) & 0x3fff) as i64, 0u128)
    } else {
        (((bits >> 113) & 0x3fff) as i64, bits & ((1u128 << 113) - 1))
    };
    let exponent = exponent - 6176;
    Ok(mage_singer::pyvalue::decimal_string(
        negative,
        &coefficient.to_string(),
        exponent,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::bson::Decimal128;

    #[test]
    fn decimals_print_as_python_prints_them() {
        for (text, want) in [
            ("12.340", "12.340"),
            ("1E+40", "1E+40"),
            ("0.1", "0.1"),
            ("-0.000001", "-0.000001"),
            ("0.0000001", "1E-7"),
            ("123", "123"),
            ("1.0E+3", "1.0E+3"),
            ("-0", "-0"),
        ] {
            let d: Decimal128 = text.parse().unwrap();
            assert_eq!(decimal_text(&d.bytes()).unwrap(), want, "{text}");
        }
    }

    #[test]
    fn decimals_format_fixed_as_pandas_wrote_them() {
        for (text, want) in [
            ("12.340", "12.340"),
            ("1E+40", "10000000000000000000000000000000000000000"),
            ("0.1", "0.1"),
            ("-0.000001", "-0.000001"),
            ("1E-7", "0.0000001"),
            ("-0", "-0"),
            ("1.0E+3", "1000"),
            ("0E-5", "0.00000"),
        ] {
            assert_eq!(fixed(text), want, "{text}");
        }
    }

    #[test]
    fn uuid_and_binary_keys_bookmark_and_read_back() {
        let uuid = Bson::Binary(Binary {
            subtype: BinarySubtype::Uuid,
            bytes: (1..=16).collect(),
        });
        let (text, kind) = bson_to_string(&uuid).unwrap();
        assert_eq!(
            (text.as_str(), kind),
            ("01020304-0506-0708-090a-0b0c0d0e0f10", "UUID")
        );
        assert_eq!(string_to_bson(&text, kind).unwrap(), uuid);
        let bytes = Bson::Binary(Binary {
            subtype: BinarySubtype::Generic,
            bytes: vec![0, 3],
        });
        let (text, kind) = bson_to_string(&bytes).unwrap();
        assert_eq!((text.as_str(), kind), ("AAM=", "bytes"));
        assert_eq!(string_to_bson(&text, kind).unwrap(), bytes);
        // Other binary subtypes (a legacy UUID's byte order is the driver's) stay refused.
        let legacy = Bson::Binary(Binary {
            subtype: BinarySubtype::UuidOld,
            bytes: vec![0; 16],
        });
        assert!(bson_to_string(&legacy).is_err());
        assert!(string_to_bson("not a uuid", "UUID").is_err());
    }

    #[test]
    fn dates_print_as_singer_strftime() {
        assert_eq!(micros_text(0).unwrap(), "1970-01-01T00:00:00.000000Z");
        assert_eq!(micros_text(-1).unwrap(), "1969-12-31T23:59:59.999999Z");
        assert_eq!(
            micros_text(1_767_323_045_123_000).unwrap(),
            "2026-01-02T03:04:05.123000Z"
        );
        assert!(micros_text(-62_135_596_800_000_001).is_none());
    }

    #[test]
    fn discovery_types_columns_as_column_schema() {
        let schema = |counts: &[(&'static str, u64)]| column_schema(counts).dumps();
        assert_eq!(
            schema(&[("integer", 2), ("string", 1)]),
            r#"{"type": ["null", "integer", "string"]}"#
        );
        assert_eq!(
            schema(&[("integer", 1), ("float", 1)]),
            r#"{"type": ["null", "number"]}"#
        );
        assert_eq!(
            schema(&[("date", 1), ("null", 1)]),
            r#"{"type": ["null", "string"], "format": "date-time"}"#
        );
        assert_eq!(schema(&[("null", 3)]), r#"{"type": ["null", "string"]}"#);
        assert_eq!(
            schema(&[("oid", 1), ("date", 1)]),
            r#"{"type": ["null", "string"], "format": "date-time"}"#
        );
    }
}
