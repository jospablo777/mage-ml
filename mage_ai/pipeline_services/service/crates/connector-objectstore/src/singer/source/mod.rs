//! The Amazon S3, Google Cloud Storage and Azure Blob Storage Singer sources (ADR-0050):
//! what `sources/amazon_s3`, `sources/google_cloud_storage` and `sources/azure_blob_storage`
//! read, through the engine's source driver ([`mage_singer::source`]).
//!
//! Amazon S3: a stream per `table_configs` entry (`prefix`, `search_pattern`, `table_name`),
//! or one for the config's `prefix` and `search_pattern`, named after the folders of its
//! first object. Its objects are the non-empty ones whose key starts with the prefix and
//! contains a match of the pattern (a regular expression), in key order; its columns are the
//! first object's, and `_s3_last_modified`, the time each object was written. INCREMENTAL
//! streams by `_s3_last_modified` read only the objects written after the bookmark.
//!
//! Google Cloud Storage: a stream per non-empty object under `prefix` whose name ends in
//! `.<file_type>`, named after the object without its extension (dots become `_`).
//!
//! Azure Blob Storage: one stream, named after the folders of the first non-empty blob
//! under `prefix` in `container_name`, typed by it; a sync reads every blob under the prefix.
//! The account comes from `connection_string` ([`super::azure_builder`]).
//!
//! Objects are CSV or Parquet: the config's `file_type` (S3), else `.parquet` or `.csv` in
//! the key; other objects have no rows. CSV is typed as Polars typed it for the Python
//! programs ([`csv`]), Parquet values written as pandas wrote them ([`values`]). Each object
//! is downloaded to a temporary file, the next one downloading while it is read; Parquet is
//! read a batch at a time, CSV in two passes (the columns' types, then the values), so an
//! object's size never sets the memory used.
//!
//! As the Python programs: a STATE line after each record of an INCREMENTAL stream, counts
//! of 0, a sample of each stream's first object. Different on purpose: a missing `prefix`
//! reads the whole bucket (Python failed), and GCS CSV that is not UTF-8 is decoded from
//! the encoding it looks like with chardetng rather than `charset_normalizer`.

pub mod csv;
pub mod values;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use futures_util::StreamExt;
use mage_singer::source::{Counts, Log, RowLines, SourceSession, StreamPlan};
use mage_singer::{PyValue, SingerError};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use tokio::runtime::Handle;
use tokio::task::JoinHandle;

use super::{Program, store, text};

/// A `search_pattern`, as Python's `re.search` uses it.
fn pattern(value: Option<String>) -> Result<Option<regex::Regex>, SingerError> {
    value
        .map(|p| {
            regex::Regex::new(&p)
                .map_err(|e| invalid(format!("search_pattern {p} is not valid: {e}")))
        })
        .transpose()
}

/// The time each S3 object was written, a column of every S3 stream.
pub const MODIFIED: &str = "_s3_last_modified";

/// Rows per Parquet batch.
const PARQUET_BATCH: usize = 8192;

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Csv,
    Parquet,
    /// Neither: the object has no rows.
    Other,
}

/// The objects of an S3 stream.
#[derive(Debug, Clone)]
struct Place {
    prefix: String,
    pattern: Option<regex::Regex>,
    /// The stream's name, else the first object's folders.
    table_name: Option<String>,
}

/// An object to read.
#[derive(Debug, Clone)]
pub struct Object {
    pub key: String,
    location: Path,
    size: u64,
    /// `LastModified.strftime('%Y-%m-%d %H:%M:%S.%f')`, as the bookmark compares it.
    pub modified: String,
}

impl Object {
    fn new(meta: ObjectMeta) -> Object {
        Object {
            key: meta.location.as_ref().to_string(),
            modified: meta
                .last_modified
                .format("%Y-%m-%d %H:%M:%S.%6f")
                .to_string(),
            location: meta.location,
            size: meta.size,
        }
    }
}

/// A file's columns: their names and JSON schema types.
pub type Columns = Vec<(String, &'static str)>;

pub struct FileSource {
    handle: Handle,
    program: Program,
    store: Arc<dyn ObjectStore>,
    bucket: String,
    config: PyValue,
}

impl FileSource {
    pub fn connect(
        handle: Handle,
        program: Program,
        config: &PyValue,
    ) -> Result<FileSource, SingerError> {
        let key = match program {
            Program::AzureBlobStorage => "container_name",
            _ => "bucket",
        };
        let bucket = text(config, key).filter(|b| !b.is_empty()).ok_or_else(|| {
            invalid(format!(
                "The {} source needs {key} in its config.",
                program.label()
            ))
        })?;
        let store = store(program, config, &bucket)?;
        Ok(FileSource {
            handle,
            program,
            store,
            bucket,
            config: config.clone(),
        })
    }

    /// A source reading `store` (tests).
    pub fn with_store(
        handle: Handle,
        program: Program,
        store: Arc<dyn ObjectStore>,
        config: &PyValue,
    ) -> FileSource {
        FileSource {
            handle,
            program,
            store,
            bucket: "test".into(),
            config: config.clone(),
        }
    }

    /// `--test_connection`: the bucket answers with these credentials.
    pub fn check(&self) -> Result<(), SingerError> {
        self.handle.block_on(async {
            match self.store.list(None).next().await {
                None | Some(Ok(_)) => Ok(()),
                Some(Err(e)) => Err(invalid(format!("{}: {e}", self.program.label()))),
            }
        })
    }

    fn url(&self, key: &str) -> String {
        match self.program {
            Program::AmazonS3 => format!("s3://{}/{key}", self.bucket),
            Program::GoogleCloudStorage => format!("gs://{}/{key}", self.bucket),
            Program::AzureBlobStorage => format!("az://{}/{key}", self.bucket),
        }
    }

    /// The non-empty objects whose key starts with `prefix` (text, not folders), in key
    /// order.
    fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>, SingerError> {
        // Listed from the prefix's folder, as object_store lists folders.
        let folder = prefix.rsplit_once('/').map_or("", |(folder, _)| folder);
        let folder = (!folder.is_empty())
            .then(|| Path::parse(folder))
            .transpose()
            .map_err(|e| invalid(format!("prefix {prefix}: {e}")))?;
        let mut found = self.handle.block_on(async {
            let mut listing = self.store.list(folder.as_ref());
            let mut found = Vec::new();
            while let Some(item) = listing.next().await {
                let meta = item.map_err(|e| {
                    invalid(format!("{}: listing {prefix}: {e}", self.program.label()))
                })?;
                if meta.size > 0 && meta.location.as_ref().starts_with(prefix) {
                    found.push(meta);
                }
            }
            Ok::<_, SingerError>(found)
        })?;
        found.sort_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
        Ok(found)
    }

    /// S3: the config's prefix and `search_pattern`.
    fn config_place(&self) -> Result<Place, SingerError> {
        Ok(Place {
            prefix: text(&self.config, "prefix").unwrap_or_default(),
            pattern: pattern(text(&self.config, "search_pattern"))?,
            table_name: None,
        })
    }

    /// S3: the streams' places, from `table_configs` or the config.
    fn places(&self) -> Result<Vec<Place>, SingerError> {
        let configs: Vec<&PyValue> = self
            .config
            .get("table_configs")
            .and_then(PyValue::as_list)
            .unwrap_or_default()
            .iter()
            .filter(|c| {
                ["prefix", "search_pattern", "table_name"].iter().all(|k| {
                    c.as_dict()
                        .is_some_and(|d| d.iter().any(|(key, _)| key == k))
                })
            })
            .collect();
        if configs.is_empty() {
            return Ok(vec![self.config_place()?]);
        }
        configs
            .into_iter()
            .map(|c| {
                Ok(Place {
                    prefix: text(c, "prefix").unwrap_or_default(),
                    pattern: pattern(text(c, "search_pattern"))?,
                    table_name: text(c, "table_name"),
                })
            })
            .collect()
    }

    /// A place's objects, as `list_objects` found them.
    fn objects(&self, place: &Place) -> Result<Vec<Object>, SingerError> {
        Ok(self
            .list(&place.prefix)?
            .into_iter()
            .filter(|m| {
                place
                    .pattern
                    .as_ref()
                    .is_none_or(|p| p.is_match(m.location.as_ref()))
            })
            .map(Object::new)
            .collect())
    }

    /// GCS: every non-empty object under the config's prefix, with its stream's name.
    fn gcs_objects(&self) -> Result<Vec<(String, Object)>, SingerError> {
        let prefix = text(&self.config, "prefix").unwrap_or_default();
        Ok(self
            .list(&prefix)?
            .into_iter()
            .map(|meta| {
                let object = Object::new(meta);
                (gcs_stream_id(&object.key), object)
            })
            .collect())
    }

    fn format(&self, key: &str) -> Format {
        if self.program == Program::AmazonS3 {
            match text(&self.config, "file_type").as_deref() {
                Some("csv") => return Format::Csv,
                Some("parquet") => return Format::Parquet,
                _ => {}
            }
        }
        if key.contains(".parquet") {
            Format::Parquet
        } else if key.contains(".csv") {
            Format::Csv
        } else {
            Format::Other
        }
    }

    /// Starts downloading an object into a temporary file, a chunk at a time (deleted when
    /// the file is dropped).
    fn fetch(&self, object: &Object) -> JoinHandle<Result<std::fs::File, String>> {
        let store = self.store.clone();
        let location = object.location.clone();
        self.handle.spawn(async move {
            use tokio::io::AsyncWriteExt;
            let mut chunks = store
                .get(&location)
                .await
                .map_err(|e| e.to_string())?
                .into_stream();
            let file = tempfile::tempfile().map_err(|e| format!("a temporary file: {e}"))?;
            let mut out = tokio::fs::File::from_std(file);
            while let Some(chunk) = chunks.next().await {
                out.write_all(&chunk.map_err(|e| e.to_string())?)
                    .await
                    .map_err(|e| format!("a temporary file: {e}"))?;
            }
            out.flush()
                .await
                .map_err(|e| format!("a temporary file: {e}"))?;
            Ok(out.into_std().await)
        })
    }

    fn wait(
        &self,
        object: &Object,
        download: JoinHandle<Result<std::fs::File, String>>,
    ) -> Result<std::fs::File, SingerError> {
        self.handle
            .block_on(download)
            .map_err(|e| invalid(format!("{}: {e}", self.url(&object.key))))?
            .map_err(|e| invalid(format!("{}: {e}", self.url(&object.key))))
    }

    /// An object's columns for discovery: a Parquet file's from its footer (two range
    /// reads), a CSV file's from all of it.
    fn discovered_columns(&self, object: &Object) -> Result<Columns, SingerError> {
        match self.format(&object.key) {
            Format::Parquet => {
                let fail = |e: String| invalid(format!("{}: {e}", self.url(&object.key)));
                let size = object.size;
                let location = &object.location;
                let metadata = self.handle.block_on(async {
                    if size < 12 {
                        return Err(fail("not a Parquet file".into()));
                    }
                    let tail = self
                        .store
                        .get_range(location, size - 8..size)
                        .await
                        .map_err(|e| fail(e.to_string()))?;
                    if &tail[4..] != b"PAR1" {
                        return Err(fail("not a Parquet file (no PAR1 at its end)".into()));
                    }
                    let length =
                        u64::from(u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]));
                    if length + 12 > size {
                        return Err(fail("not a Parquet file (its footer is cut)".into()));
                    }
                    self.store
                        .get_range(location, size - 8 - length..size - 8)
                        .await
                        .map_err(|e| fail(e.to_string()))
                })?;
                let metadata =
                    parquet::file::metadata::ParquetMetaDataReader::decode_metadata(&metadata)
                        .map_err(|e| fail(e.to_string()))?;
                let file = metadata.file_metadata();
                let schema = parquet::arrow::parquet_to_arrow_schema(
                    file.schema_descr(),
                    file.key_value_metadata(),
                )
                .map_err(|e| fail(e.to_string()))?;
                Ok(schema
                    .fields()
                    .iter()
                    .map(|f| (f.name().clone(), values::json_type(f.data_type())))
                    .collect())
            }
            Format::Csv => {
                let file = self.wait(object, self.fetch(object))?;
                self.columns(object, &file)
            }
            Format::Other => Ok(Vec::new()),
        }
    }

    /// A file's columns, as discovery types them.
    pub fn columns(&self, object: &Object, file: &std::fs::File) -> Result<Columns, SingerError> {
        let fail = |e: String| invalid(format!("{}: {e}", self.url(&object.key)));
        let file = || file.try_clone().map_err(|e| fail(e.to_string()));
        match self.format(&object.key) {
            Format::Csv => {
                let text = csv::text(file()?).map_err(fail)?;
                let header =
                    csv::header_from(text.reader().map_err(fail)?, csv::Options::default())
                        .map_err(fail)?;
                Ok(header
                    .names
                    .into_iter()
                    .zip(header.kinds.iter().map(|k| k.json_type()))
                    .collect())
            }
            Format::Parquet => {
                let builder = ParquetRecordBatchReaderBuilder::try_new(file()?)
                    .map_err(|e| fail(e.to_string()))?;
                Ok(builder
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| (f.name().clone(), values::json_type(f.data_type())))
                    .collect())
            }
            Format::Other => Ok(Vec::new()),
        }
    }

    /// Each row of an object, its values in `names` order: the file's columns by name,
    /// `_s3_last_modified` as the object's time (S3), null for the others.
    pub fn rows(
        &self,
        object: &Object,
        file: std::fs::File,
        names: &[String],
        each: &mut dyn FnMut(Vec<PyValue>) -> Result<(), SingerError>,
    ) -> Result<(), SingerError> {
        // Where each wanted value comes from.
        enum From {
            Column(usize),
            Modified,
            Missing,
        }

        let url = self.url(&object.key);
        let fail = |e: String| invalid(format!("{url}: {e}"));
        let modified = (self.program == Program::AmazonS3).then_some(object.modified.as_str());
        let sources = |columns: &[String]| -> Vec<From> {
            names
                .iter()
                .map(|name| {
                    if modified.is_some() && name == MODIFIED {
                        From::Modified
                    } else {
                        columns
                            .iter()
                            .position(|c| c == name)
                            .map_or(From::Missing, From::Column)
                    }
                })
                .collect()
        };
        let mut failure: Option<SingerError> = None;
        match self.format(&object.key) {
            Format::Csv => {
                // Two passes over the file: the columns' types, then the values.
                let text = csv::text(file).map_err(fail)?;
                let options = csv::Options::default();
                let header =
                    csv::header_from(text.reader().map_err(fail)?, options).map_err(fail)?;
                let from = sources(&header.names);
                csv::for_each_row_from(text.reader().map_err(fail)?, &header, options, |row| {
                    let values = from
                        .iter()
                        .map(|f| match f {
                            From::Column(i) => row[*i].clone(),
                            From::Modified => PyValue::Str(modified.unwrap_or_default().into()),
                            From::Missing => PyValue::Null,
                        })
                        .collect();
                    each(values).map_err(|e| {
                        let message = e.to_string();
                        failure = Some(e);
                        message
                    })
                })
                .map_err(|e| failure.take().unwrap_or_else(|| fail(e)))?;
            }
            Format::Parquet => {
                let builder = ParquetRecordBatchReaderBuilder::try_new(file)
                    .map_err(|e| fail(e.to_string()))?;
                let zones = zones(builder.metadata().file_metadata().key_value_metadata());
                let reader = builder
                    .with_batch_size(PARQUET_BATCH)
                    .build()
                    .map_err(|e| fail(e.to_string()))?;
                for batch in reader {
                    let batch = with_zones(batch.map_err(|e| fail(e.to_string()))?, &zones)
                        .map_err(fail)?;
                    let schema = batch.schema();
                    let columns: Vec<String> =
                        schema.fields().iter().map(|f| f.name().clone()).collect();
                    let from = sources(&columns);
                    for row in 0..batch.num_rows() {
                        let mut values = Vec::with_capacity(from.len());
                        for (f, name) in from.iter().zip(names) {
                            values.push(match f {
                                From::Column(i) => values::value(batch.column(*i).as_ref(), row)
                                    .map_err(|e| fail(format!("column {name}: {e}")))?,
                                From::Modified => PyValue::Str(modified.unwrap_or_default().into()),
                                From::Missing => PyValue::Null,
                            });
                        }
                        each(values)?;
                    }
                }
            }
            Format::Other => {}
        }
        Ok(())
    }

    /// `--discover`: the catalog, as the Python program prints it.
    pub fn discover(&self) -> Result<PyValue, SingerError> {
        let mut streams = Vec::new();
        match self.program {
            Program::AmazonS3 => {
                for place in self.places()? {
                    let objects = self.objects(&place)?;
                    let Some(first) = objects.first() else {
                        continue;
                    };
                    let name = place
                        .table_name
                        .clone()
                        .unwrap_or_else(|| s3_stream_id(&first.key));
                    let mut columns = self.discovered_columns(first)?;
                    match columns.iter_mut().find(|(n, _)| n == MODIFIED) {
                        Some(column) => column.1 = MODIFIED,
                        None => columns.push((MODIFIED.into(), MODIFIED)),
                    }
                    streams.push(catalog_entry(&name, &columns, true));
                }
            }
            Program::GoogleCloudStorage => {
                let suffix = format!(
                    ".{}",
                    text(&self.config, "file_type").unwrap_or_else(|| "None".into())
                );
                for (name, object) in self.gcs_objects()? {
                    if !object.key.ends_with(&suffix) {
                        continue;
                    }
                    let columns = self.discovered_columns(&object)?;
                    streams.push(catalog_entry(&name, &columns, false));
                }
            }
            Program::AzureBlobStorage => {
                // One stream, named after the first blob's folders, typed by it.
                if let Some(first) = self.azure_objects()?.first() {
                    let columns = self.discovered_columns(first)?;
                    streams.push(catalog_entry(&s3_stream_id(&first.key), &columns, false));
                }
            }
        }
        Ok(PyValue::Dict(vec![(
            "streams".into(),
            PyValue::List(streams),
        )]))
    }

    /// The objects a stream reads, in order.
    fn stream_objects(&self, stream: &str) -> Result<Vec<Object>, SingerError> {
        match self.program {
            Program::AmazonS3 => {
                // The table_configs entry named as the stream, else the config's place.
                let places = self.places()?;
                match places
                    .iter()
                    .find(|p| p.table_name.as_deref() == Some(stream))
                {
                    Some(place) => self.objects(place),
                    None => self.objects(&self.config_place()?),
                }
            }
            Program::GoogleCloudStorage => Ok(self
                .gcs_objects()?
                .into_iter()
                .filter(|(name, _)| name == stream)
                .map(|(_, object)| object)
                .collect()),
            // Every blob under the prefix: the source has one stream.
            Program::AzureBlobStorage => self.azure_objects(),
        }
    }

    /// Azure: every non-empty blob under the config's prefix.
    fn azure_objects(&self) -> Result<Vec<Object>, SingerError> {
        let prefix = text(&self.config, "prefix").unwrap_or_default();
        Ok(self.list(&prefix)?.into_iter().map(Object::new).collect())
    }

    /// `--load_sample_data`: each stream's first object, every column of it, as records.
    pub fn sample(&self, streams: &[String]) -> Result<Vec<(String, Vec<PyValue>)>, SingerError> {
        let mut samples = Vec::new();
        for stream in streams {
            let objects = self.stream_objects(stream)?;
            let Some(first) = objects.first() else {
                samples.push((stream.clone(), Vec::new()));
                continue;
            };
            let file = self.wait(first, self.fetch(first))?;
            let mut names: Vec<String> = self
                .columns(first, &file)?
                .into_iter()
                .map(|(n, _)| n)
                .collect();
            if self.program == Program::AmazonS3 && !names.iter().any(|n| n == MODIFIED) {
                names.push(MODIFIED.into());
            }
            let mut records = Vec::new();
            self.rows(first, file, &names, &mut |values| {
                records.push(PyValue::Dict(names.iter().cloned().zip(values).collect()));
                Ok(())
            })?;
            samples.push((stream.clone(), records));
        }
        Ok(samples)
    }

    /// Syncs the catalog's selected streams.
    pub fn sync(
        &self,
        catalog: &PyValue,
        state: Option<&PyValue>,
        selected: Option<&[String]>,
        out: &mut dyn std::io::Write,
        log: Log<'_>,
    ) -> Result<Counts, SingerError> {
        let mut plans = mage_singer::source::plan(
            &as_table_reads(catalog),
            state,
            &PyValue::Dict(Vec::new()),
            selected,
            &mage_singer::source::SqlDialect::Postgres {
                schema: String::new(),
            },
            mage_singer::source::Batch::default(),
        )?;
        let entries = catalog
            .get("streams")
            .and_then(PyValue::as_list)
            .unwrap_or_default();
        for plan in &mut plans {
            // Nothing is queried: the log names no query.
            plan.query.clear();
            let method = entries
                .iter()
                .find(|e| {
                    e.get("tap_stream_id").and_then(PyValue::as_str) == Some(&plan.tap_stream_id)
                })
                .and_then(|e| e.get("replication_method"))
                .and_then(PyValue::as_str);
            if method == Some("LOG_BASED") {
                // Read as FULL_TABLE (with the bookmark, if any), as the Python source did;
                // the SCHEMA line keeps the stream's method.
                let mut line = PyValue::parse(&plan.schema_line)?;
                line.set("replication_method", PyValue::Str("LOG_BASED".into()));
                plan.schema_line = line.simplejson();
                plan.replication_method = "LOG_BASED".into();
            }
        }
        let mut session = Session {
            source: self,
            state,
        };
        mage_singer::source::sync(
            &plans,
            &mut session,
            out,
            log,
            mage_singer::RetryPolicy::from_env(),
            &std::thread::sleep,
        )
    }
}

/// The zones the file's Arrow schema gives its date-time columns. arrow-rs keeps a zone
/// only when the stored unit is the declared one, and pyarrow stores seconds as
/// milliseconds: `timestamp[s, tz=+05:30]` came back as `+00:00`.
fn zones(metadata: Option<&Vec<parquet::file::metadata::KeyValue>>) -> Vec<(String, Arc<str>)> {
    use base64::Engine;
    let Some(encoded) = metadata
        .and_then(|pairs| {
            pairs
                .iter()
                .find(|kv| kv.key == parquet::arrow::ARROW_SCHEMA_META_KEY)
        })
        .and_then(|kv| kv.value.as_deref())
    else {
        return Vec::new();
    };
    let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(encoded) else {
        return Vec::new();
    };
    // An IPC message, after its continuation marker and length.
    let message = if bytes.len() > 8 && bytes[..4] == [0xff; 4] {
        &bytes[8..]
    } else {
        &bytes[..]
    };
    let Some(schema) = arrow_ipc::root_as_message(message)
        .ok()
        .and_then(|m| m.header_as_schema())
    else {
        return Vec::new();
    };
    let Ok(schema) = arrow_ipc::convert::try_fb_to_schema(schema) else {
        return Vec::new();
    };
    schema
        .fields()
        .iter()
        .filter_map(|f| match f.data_type() {
            arrow_schema::DataType::Timestamp(_, Some(zone)) => {
                Some((f.name().clone(), zone.clone()))
            }
            _ => None,
        })
        .collect()
}

/// The batch with its date-time columns in their files' zones.
fn with_zones(
    batch: arrow_array::RecordBatch,
    zones: &[(String, Arc<str>)],
) -> Result<arrow_array::RecordBatch, String> {
    use arrow_schema::DataType;
    let schema = batch.schema();
    let mut changed = false;
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        let zone = zones
            .iter()
            .find(|(n, _)| n == field.name())
            .map(|(_, z)| z);
        match (field.data_type(), zone) {
            (DataType::Timestamp(unit, read), Some(zone)) if read.as_ref() != Some(zone) => {
                let wanted = DataType::Timestamp(*unit, Some(zone.clone()));
                columns.push(arrow_cast::cast(column, &wanted).map_err(|e| e.to_string())?);
                fields.push(Arc::new(field.as_ref().clone().with_data_type(wanted)));
                changed = true;
            }
            _ => {
                columns.push(column.clone());
                fields.push(field.clone());
            }
        }
    }
    if !changed {
        return Ok(batch);
    }
    arrow_array::RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns)
        .map_err(|e| e.to_string())
}

/// The catalog with `LOG_BASED` streams read as `FULL_TABLE`: files have no log.
fn as_table_reads(catalog: &PyValue) -> PyValue {
    let mut copy = catalog.clone();
    if let Some(PyValue::List(streams)) = catalog.get("streams") {
        let streams = streams
            .iter()
            .map(|s| {
                let mut s = s.clone();
                if s.get("replication_method").and_then(PyValue::as_str) == Some("LOG_BASED") {
                    s.set("replication_method", PyValue::Str("FULL_TABLE".into()));
                }
                s
            })
            .collect();
        copy.set("streams", PyValue::List(streams));
    }
    copy
}

struct Session<'a> {
    source: &'a FileSource,
    state: Option<&'a PyValue>,
}

impl SourceSession for Session<'_> {
    fn open(&mut self) -> Result<(), SingerError> {
        Ok(())
    }

    fn read(&mut self, stream: &StreamPlan, rows: &mut RowLines<'_>) -> Result<(), SingerError> {
        let source = self.source;
        // load_data's bookmark: objects written after it (S3, INCREMENTAL or LOG_BASED).
        let bookmark = match (source.program, stream.replication_method.as_str()) {
            (Program::AmazonS3, "INCREMENTAL" | "LOG_BASED") => self
                .state
                .and_then(|s| s.get("bookmarks"))
                .and_then(|b| b.get(&stream.tap_stream_id))
                .and_then(|b| b.get(MODIFIED))
                .filter(|v| !v.is_null())
                .map(PyValue::py_str_any),
            _ => None,
        };
        let objects: Vec<Object> = source
            .stream_objects(&stream.tap_stream_id)?
            .into_iter()
            .filter(|o| bookmark.as_ref().is_none_or(|b| o.modified > *b))
            .collect();
        let names = stream.record_columns();
        let mut next = objects.first().map(|o| source.fetch(o));
        for (index, object) in objects.iter().enumerate() {
            let download = next.take().expect("each object's download is started");
            let file = source.wait(object, download)?;
            next = objects.get(index + 1).map(|o| source.fetch(o));
            source.rows(object, file, &names, &mut |values| rows.row(values))?;
        }
        Ok(())
    }
}

/// `'_'.join(key.split('/')[:-1])`: the object's folders.
pub fn s3_stream_id(key: &str) -> String {
    let parts: Vec<&str> = key.split('/').collect();
    parts[..parts.len() - 1].join("_")
}

/// `'_'.join(key.split('.')[:-1])`: the object's name without its extension.
pub fn gcs_stream_id(key: &str) -> String {
    let parts: Vec<&str> = key.split('.').collect();
    parts[..parts.len() - 1].join("_")
}

/// A discovered stream, as `CatalogEntry.to_dict()` writes it.
fn catalog_entry(name: &str, columns: &[(String, &'static str)], s3: bool) -> PyValue {
    let str_ = |s: &str| PyValue::Str(s.into());
    let property = |kind: &str| {
        if kind == MODIFIED {
            PyValue::Dict(vec![
                ("format".into(), str_("date-time")),
                ("type".into(), PyValue::List(vec![str_("string")])),
            ])
        } else {
            PyValue::Dict(vec![(
                "type".into(),
                PyValue::List(vec![str_("null"), str_(kind)]),
            )])
        }
    };
    let mut root = vec![
        ("table-key-properties".into(), PyValue::List(Vec::new())),
        ("forced-replication-method".into(), str_("FULL_TABLE")),
    ];
    if s3 {
        root.push((
            "valid-replication-keys".into(),
            PyValue::List(vec![str_(MODIFIED)]),
        ));
    }
    root.push(("inclusion".into(), str_("available")));
    root.push(("schema-name".into(), str_(name)));
    let mut metadata = vec![PyValue::Dict(vec![
        ("breadcrumb".into(), PyValue::List(Vec::new())),
        ("metadata".into(), PyValue::Dict(root)),
    ])];
    for (column, _) in columns {
        let inclusion = if s3 && column == MODIFIED {
            "automatic"
        } else {
            "available"
        };
        metadata.push(PyValue::Dict(vec![
            (
                "breadcrumb".into(),
                PyValue::List(vec![str_("properties"), str_(column)]),
            ),
            (
                "metadata".into(),
                PyValue::Dict(vec![("inclusion".into(), str_(inclusion))]),
            ),
        ]));
    }
    let properties = columns
        .iter()
        .map(|(column, kind)| (column.clone(), property(kind)))
        .collect();
    PyValue::Dict(vec![
        ("tap_stream_id".into(), str_(name)),
        ("replication_method".into(), str_("FULL_TABLE")),
        ("key_properties".into(), PyValue::List(Vec::new())),
        (
            "schema".into(),
            PyValue::Dict(vec![
                ("properties".into(), PyValue::Dict(properties)),
                ("type".into(), str_("object")),
            ]),
        ),
        ("stream".into(), str_(name)),
        ("metadata".into(), PyValue::List(metadata)),
        ("auto_add_new_fields".into(), PyValue::Bool(false)),
        ("unique_conflict_method".into(), str_("UPDATE")),
    ])
}
