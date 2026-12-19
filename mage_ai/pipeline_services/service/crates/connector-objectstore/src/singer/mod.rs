//! The Amazon S3 and Google Cloud Storage Singer destinations (ADR-0050): what
//! `destinations/amazon_s3` and `destinations/google_cloud_storage` write, through the
//! engine's Singer driver ([`mage_singer::destination`]).
//!
//! Each batch is one object, `<object_key_path>/<table>[/<date_partition_format>]/` and
//! `<%Y%m%d-%H%M%S-%f>-<8 hex>.<parquet|csv>`, holding the frame the Python programs build
//! from the records ([`mage_singer::pandas`]): the same columns, types, values and pandas metadata in
//! Parquet, the same text in CSV.
//!
//! A `role_arn` without keys is assumed through STS ([`assume_role`]). Different on purpose:
//! Unicode digits in text that an integer column converts are kept as text.

pub mod arrow;
pub use mage_aws::assume_role;
pub mod source;

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use futures_util::StreamExt;
use mage_singer::destination::{Records, StreamSchema, Writer};
use mage_singer::{PyValue, SingerError};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use tokio::runtime::Handle;

/// Records per parsing task.
const CHUNK: usize = 4096;

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Program {
    AmazonS3,
    GoogleCloudStorage,
    /// A source only (`sources/azure_blob_storage`).
    AzureBlobStorage,
}

impl Program {
    pub fn label(self) -> &'static str {
        match self {
            Program::AmazonS3 => "Amazon S3",
            Program::GoogleCloudStorage => "Google Cloud Storage",
            Program::AzureBlobStorage => "Azure Blob Storage",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FileType {
    Parquet,
    Csv,
}

/// The objects' place and format, from the program's config.
#[derive(Debug, Clone, PartialEq)]
pub struct Settings {
    pub program: Program,
    pub bucket: String,
    /// `<object_key_path>/<table>`, as os.path.join makes it.
    pub prefix: String,
    pub file_type: FileType,
    pub date_partition_format: Option<String>,
    pub column_header_format: Option<String>,
}

pub(crate) fn text(config: &PyValue, key: &str) -> Option<String> {
    match config.get(key) {
        Some(PyValue::Str(s)) => Some(s.clone()),
        Some(v) if !v.is_null() => Some(v.py_str_any()),
        _ => None,
    }
}

/// Python's posixpath.join.
pub fn posix_join(parts: &[&str]) -> String {
    let mut path = String::new();
    for (index, part) in parts.iter().enumerate() {
        if index > 0 && part.starts_with('/') {
            path = part.to_string();
        } else if index == 0 || path.is_empty() || path.ends_with('/') {
            path.push_str(part);
        } else {
            path.push('/');
            path.push_str(part);
        }
    }
    path
}

impl Settings {
    pub fn new(program: Program, config: &PyValue) -> Result<Settings, SingerError> {
        let name = program.label();
        if program == Program::AzureBlobStorage {
            return Err(invalid(format!("The engine has no {name} destination.")));
        }
        let needs = |key: &str| {
            text(config, key).ok_or_else(|| {
                invalid(format!("The {name} destination needs {key} in its config."))
            })
        };
        let bucket = needs("bucket")?;
        let key_path = match program {
            Program::AmazonS3 => needs("object_key_path")?,
            _ => text(config, "object_key_path").unwrap_or_default(),
        };
        let table = needs("table")?;
        let file_type = match text(config, "file_type").as_deref() {
            Some("parquet") => FileType::Parquet,
            Some("csv") => FileType::Csv,
            other => {
                return Err(invalid(format!(
                    "File type {} is not supported.",
                    other.unwrap_or("None")
                )));
            }
        };
        Ok(Settings {
            program,
            bucket,
            prefix: posix_join(&[&key_path, &table]),
            file_type,
            date_partition_format: text(config, "date_partition_format").filter(|f| !f.is_empty()),
            column_header_format: match program {
                Program::AmazonS3 => text(config, "column_header_format"),
                _ => None,
            },
        })
    }
}

/// The store for the program's bucket, with its credentials.
pub(crate) fn store(
    program: Program,
    config: &PyValue,
    bucket: &str,
) -> Result<Arc<dyn ObjectStore>, SingerError> {
    let fail = |e: object_store::Error| invalid(format!("{}: {e}", program.label()));
    Ok(match program {
        Program::AmazonS3 => {
            // singer-io tap-s3-csv's names (SINGER_GAPS E4).
            let config = &mage_singer::aws_names::tap_aws_config(config);
            let mut builder = object_store::aws::AmazonS3Builder::from_env()
                .with_bucket_name(bucket)
                .with_region(text(config, "aws_region").unwrap_or_else(|| "us-west-2".into()));
            let key = text(config, "aws_access_key_id");
            let secret = text(config, "aws_secret_access_key");
            match (
                key,
                secret,
                text(config, "role_arn").filter(|r| !r.is_empty()),
            ) {
                // A role and no keys: the role's credentials, as the Python program assumed it.
                (None, None, Some(role)) => {
                    let region = text(config, "aws_region").unwrap_or_else(|| "us-west-2".into());
                    let session = text(config, "role_session_name")
                        .unwrap_or_else(|| "mage-data-integration".into());
                    let role = assume_role::AssumedRole::new(&role, &session, &region)
                        .map_err(invalid)?
                        .with_external_id(mage_singer::aws_names::external_id(config));
                    builder = builder.with_credentials(Arc::new(role));
                }
                (key, secret, _) => {
                    if let Some(key) = key {
                        builder = builder.with_access_key_id(key);
                    }
                    if let Some(secret) = secret {
                        builder = builder.with_secret_access_key(secret);
                    }
                }
            }
            if let Some(endpoint) = text(config, "aws_endpoint").filter(|e| !e.is_empty()) {
                builder = builder
                    .with_allow_http(endpoint.starts_with("http://"))
                    .with_endpoint(endpoint);
            }
            if let Some(timeout) = mage_singer::aws_names::request_timeout(config) {
                builder = builder.with_client_options(
                    object_store::ClientOptions::new()
                        .with_timeout(timeout)
                        .with_allow_http(
                            text(config, "aws_endpoint").is_some_and(|e| e.starts_with("http://")),
                        ),
                );
            }
            Arc::new(builder.build().map_err(fail)?)
        }
        Program::AzureBlobStorage => {
            let connection = text(config, "connection_string")
                .filter(|c| !c.is_empty())
                .ok_or_else(|| {
                    invalid("The Azure Blob Storage source needs connection_string in its config.")
                })?;
            azure_builder(&connection, bucket)?
                .build()
                .map(|s| Arc::new(s) as Arc<dyn ObjectStore>)
                .map_err(fail)?
        }
        Program::GoogleCloudStorage => {
            let mut builder =
                object_store::gcp::GoogleCloudStorageBuilder::from_env().with_bucket_name(bucket);
            // The destination's key file, the source's key (credentials_info) or key file;
            // else the environment's credentials, as Google's client finds them.
            match config.get("credentials_info") {
                Some(info @ PyValue::Dict(_)) => {
                    builder = builder.with_service_account_key(info.dumps());
                }
                Some(PyValue::Str(info)) if !info.is_empty() => {
                    builder = builder.with_service_account_key(info.clone());
                }
                _ => {
                    if let Some(path) = text(config, "google_application_credentials")
                        .or_else(|| text(config, "path_to_credentials_json_file"))
                        .filter(|p| !p.is_empty())
                    {
                        builder = builder.with_service_account_path(path);
                    }
                }
            }
            // An emulator, as Google's libraries reach one: no credentials.
            if let Ok(host) = std::env::var("STORAGE_EMULATOR_HOST")
                && !host.is_empty()
            {
                let url = if host.contains("://") {
                    host
                } else {
                    format!("http://{host}")
                };
                builder = builder
                    .with_base_url(&url)
                    .with_client_options(
                        object_store::ClientOptions::new()
                            .with_allow_http(url.starts_with("http:")),
                    )
                    .with_credentials(Arc::new(object_store::StaticCredentialProvider::new(
                        object_store::gcp::GcpCredential {
                            bearer: String::new(),
                        },
                    )));
            }
            Arc::new(builder.build().map_err(fail)?)
        }
    })
}

/// An Azure storage connection string's pairs (`Key=value;...`; a value may hold `=`).
pub fn connection_pairs(connection: &str) -> Vec<(String, String)> {
    connection
        .split(';')
        .filter_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            Some((key.trim().to_string(), value.trim().to_string()))
        })
        .filter(|(key, _)| !key.is_empty())
        .collect()
}

/// The container's store from a connection string, as `BlobServiceClient
/// .from_connection_string` reads it: the account and its key or SAS token, the blob
/// endpoint (or one from the endpoint suffix), and `UseDevelopmentStorage=true` for Azurite
/// (at `AZURITE_BLOB_STORAGE_URL`, by default <http://127.0.0.1:10000>).
pub fn azure_builder(
    connection: &str,
    container: &str,
) -> Result<object_store::azure::MicrosoftAzureBuilder, SingerError> {
    use object_store::azure::{AzureConfigKey, MicrosoftAzureBuilder};
    let pairs = connection_pairs(connection);
    let get = |key: &str| {
        pairs
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| v.clone())
            .filter(|v| !v.is_empty())
    };
    let mut builder = MicrosoftAzureBuilder::new().with_container_name(container);
    let emulator = get("UseDevelopmentStorage").is_some_and(|v| v.eq_ignore_ascii_case("true"));
    if emulator {
        builder = builder.with_use_emulator(true);
    }
    // The account, else the first label of the blob endpoint's host (acct.blob...).
    let account = get("AccountName").or_else(|| {
        get("BlobEndpoint")
            .and_then(|e| url::Url::parse(&e).ok())
            .and_then(|u| u.host_str().map(str::to_string))
            .filter(|host| host.contains(".blob."))
            .and_then(|host| host.split('.').next().map(str::to_string))
    });
    if let Some(account) = &account {
        builder = builder.with_account(account);
    }
    if let Some(key) = get("AccountKey") {
        builder = builder.with_access_key(key);
    }
    if let Some(sas) = get("SharedAccessSignature") {
        builder = builder.with_config(AzureConfigKey::SasKey, sas.trim_start_matches('?'));
    }
    let protocol = get("DefaultEndpointsProtocol").unwrap_or_else(|| "https".into());
    if let Some(endpoint) = get("BlobEndpoint") {
        builder = builder
            .with_allow_http(endpoint.starts_with("http:"))
            .with_endpoint(endpoint.trim_end_matches('/').to_string());
    } else if let (Some(suffix), Some(account)) = (get("EndpointSuffix"), &account) {
        builder = builder
            .with_allow_http(protocol == "http")
            .with_endpoint(format!("{protocol}://{account}.blob.{suffix}"));
    }
    if !emulator && account.is_none() && get("BlobEndpoint").is_none() {
        return Err(invalid(
            "The Azure connection_string names no AccountName (or BlobEndpoint).",
        ));
    }
    Ok(builder)
}

/// Eight random hex digits, as uuid4().hex[:8].
fn short_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
    hasher.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos()),
    );
    #[allow(
        clippy::cast_possible_truncation,
        reason = "the hash's low 32 bits name the file"
    )]
    let short = hasher.finish() as u32;
    format!("{short:08x}")
}

/// strftime of a UTC time, as Python's datetime.strftime.
fn strftime(time: &chrono::DateTime<chrono::Utc>, format: &str) -> Result<String, SingerError> {
    use std::fmt::Write;
    let mut out = String::new();
    write!(out, "{}", time.format(format)).map_err(|_| {
        invalid(format!(
            "date_partition_format {format} is not a strftime format."
        ))
    })?;
    Ok(out)
}

pub struct SingerObjects {
    handle: Handle,
    settings: Settings,
    store: Arc<dyn ObjectStore>,
    config: PyValue,
    /// Whether exact columns keep every digit: on unless the config's `exact_numbers` is
    /// false. They were float64, so 1234567890123456.78 was 1234567890123456.8.
    exact_numbers: bool,
    /// Each stream's exact columns as this run writes them, decided at its first batch.
    exact: std::collections::HashMap<String, mage_singer::pandas::ExactColumns>,
    warnings: Vec<String>,
}

impl SingerObjects {
    pub fn connect(
        handle: Handle,
        program: Program,
        config: &PyValue,
    ) -> Result<SingerObjects, SingerError> {
        let settings = Settings::new(program, config)?;
        let store = store(program, config, &settings.bucket)?;
        Ok(SingerObjects {
            handle,
            settings,
            store,
            config: config.clone(),
            exact_numbers: config.get("exact_numbers") != Some(&PyValue::Bool(false)),
            exact: std::collections::HashMap::new(),
            warnings: Vec::new(),
        })
    }

    /// How the stream's exact columns are written in this run: decimal(38, scale) with a
    /// declared scale, text without one. A dataset whose newest Parquet file has a column
    /// as a double keeps it a double (and a decimal or text column its type): files of
    /// mixed types fail readers that merge schemas. A newest file that cannot be read keeps
    /// every exact column a double for the run, with a warning naming why.
    fn exact_columns(&mut self, stream: &StreamSchema) -> mage_singer::pandas::ExactColumns {
        use mage_singer::pandas::{Exact, exact_form};
        if let Some(found) = self.exact.get(&stream.name) {
            return found.clone();
        }
        let mut forms = mage_singer::pandas::ExactColumns::new();
        if self.exact_numbers
            && let Some(PyValue::Dict(properties)) = stream.schema.get("properties")
        {
            for (name, property) in properties {
                if let Some(form) = exact_form(property) {
                    forms.insert(name.clone(), form);
                }
            }
        }
        if !forms.is_empty() && self.settings.file_type == FileType::Parquet {
            match self.existing_types() {
                Ok(None) => {}
                Ok(Some(types)) => {
                    for (name, form) in &mut forms {
                        match types.get(name) {
                            Some(
                                arrow_schema::DataType::Float64
                                | arrow_schema::DataType::Float32
                                | arrow_schema::DataType::Float16,
                            ) => *form = Exact::Float,
                            Some(arrow_schema::DataType::Decimal128(_, scale))
                                if u8::try_from(*scale).is_ok() =>
                            {
                                *form = Exact::Decimal(u8::try_from(*scale).unwrap_or(0));
                            }
                            Some(
                                arrow_schema::DataType::Utf8 | arrow_schema::DataType::LargeUtf8,
                            ) => *form = Exact::Text,
                            _ => {}
                        }
                    }
                }
                Err(reason) => {
                    let mut names: Vec<&String> = forms.keys().collect();
                    names.sort();
                    self.warnings.push(format!(
                        "The files already under {} could not be read ({reason}): the exact \
                         columns {} are written as float64 in this run, as before 0.9.4. \
                         Give the destination read access to the files, or set exact_numbers: \
                         false to keep float64.",
                        self.settings.prefix,
                        names
                            .iter()
                            .map(|n| n.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ));
                    for form in forms.values_mut() {
                        *form = Exact::Float;
                    }
                }
            }
        }
        self.exact.insert(stream.name.clone(), forms.clone());
        forms
    }

    /// The column types of the newest Parquet file under the stream's prefix, from its
    /// footer (two ranged reads); None when there is none.
    fn existing_types(
        &self,
    ) -> Result<Option<std::collections::HashMap<String, arrow_schema::DataType>>, String> {
        let prefix = Path::from(self.settings.prefix.as_str());
        let store = self.store.clone();
        self.handle.block_on(async move {
            let mut newest: Option<object_store::ObjectMeta> = None;
            let mut listed = store.list(Some(&prefix));
            while let Some(item) = listed.next().await {
                let meta = item.map_err(|e| format!("listing: {e}"))?;
                if !meta.location.as_ref().ends_with(".parquet") {
                    continue;
                }
                if newest
                    .as_ref()
                    .is_none_or(|n| meta.last_modified > n.last_modified)
                {
                    newest = Some(meta);
                }
            }
            let Some(meta) = newest else {
                return Ok(None);
            };
            let location = meta.location.clone();
            let size = meta.size;
            let broken = |why: &str| format!("{location}: {why}");
            if size < 12 {
                return Err(broken("too short to be Parquet"));
            }
            let tail = store
                .get_range(&location, (size - 8)..size)
                .await
                .map_err(|e| broken(&e.to_string()))?;
            if tail.len() != 8 || &tail[4..8] != b"PAR1" {
                return Err(broken("no Parquet footer"));
            }
            let length = u64::from(u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]));
            if length + 8 > size {
                return Err(broken("a footer longer than the file"));
            }
            let footer = store
                .get_range(&location, (size - 8 - length)..(size - 8))
                .await
                .map_err(|e| broken(&e.to_string()))?;
            let metadata = parquet::file::metadata::ParquetMetaDataReader::decode_metadata(&footer)
                .map_err(|e| broken(&e.to_string()))?;
            let file = metadata.file_metadata();
            let schema = parquet::arrow::parquet_to_arrow_schema(
                file.schema_descr(),
                file.key_value_metadata(),
            )
            .map_err(|e| broken(&e.to_string()))?;
            Ok(Some(
                schema
                    .fields()
                    .iter()
                    .map(|f| (f.name().clone(), f.data_type().clone()))
                    .collect(),
            ))
        })
    }

    /// `--test_connection`: the bucket answers with these credentials.
    pub fn check(&self) -> Result<(), SingerError> {
        self.handle.block_on(async {
            match self.store.list(None).next().await {
                None | Some(Ok(_)) => Ok(()),
                Some(Err(e)) => Err(SingerError::Retryable(format!(
                    "{}: {e}",
                    self.settings.program.label()
                ))),
            }
        })
    }

    /// The object a batch written at `time` goes to.
    pub fn key(&self, time: &chrono::DateTime<chrono::Utc>) -> Result<String, SingerError> {
        let mut parts = vec![self.settings.prefix.clone()];
        if let Some(format) = &self.settings.date_partition_format {
            parts.push(strftime(time, format)?);
        }
        let extension = match self.settings.file_type {
            FileType::Parquet => "parquet",
            FileType::Csv => "csv",
        };
        parts.push(format!(
            "{}-{}.{extension}",
            time.format("%Y%m%d-%H%M%S-%6f"),
            short_id()
        ));
        let refs: Vec<&str> = parts.iter().map(String::as_str).collect();
        Ok(posix_join(&refs))
    }
}

/// The batch's columns: records parsed on up to 8 threads, a wave of chunks at a time, each
/// wave moved into the columns before the next is parsed.
fn collect(
    records: &dyn Records,
    properties: Option<&PyValue>,
    exact: &mage_singer::pandas::ExactColumns,
) -> Result<Vec<mage_singer::pandas::Column>, SingerError> {
    let workers = std::thread::available_parallelism()
        .map_or(4, std::num::NonZero::get)
        .clamp(1, 8);
    let mut collector = mage_singer::pandas::Collector::new(records.len());
    let mut start = 0;
    while start < records.len() {
        let end = (start + workers * CHUNK).min(records.len());
        let chunks: Vec<Result<Vec<PyValue>, SingerError>> = std::thread::scope(|scope| {
            let handles: Vec<_> = (start..end)
                .step_by(CHUNK)
                .map(|from| {
                    let to = (from + CHUNK).min(end);
                    scope.spawn(move || (from..to).map(|i| records.record(i)).collect())
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().expect("a parser panicked"))
                .collect()
        });
        for chunk in chunks {
            for record in chunk? {
                collector.push(record);
            }
        }
        start = end;
    }
    collector.finish_exact(properties, exact)
}

/// The frame's Parquet file, as `to_parquet(coerce_timestamps='us')` writes it.
pub fn parquet_bytes(
    columns: &[mage_singer::pandas::Column],
    rows: usize,
) -> Result<Vec<u8>, SingerError> {
    let (fields, arrays): (Vec<_>, Vec<_>) = columns.iter().map(arrow::column).unzip();
    let metadata = std::collections::HashMap::from([(
        "pandas".to_string(),
        mage_singer::pandas::pandas_metadata(columns, rows).to_string(),
    )]);
    let schema = Arc::new(Schema::new_with_metadata(fields, metadata));
    let batch = if arrays.is_empty() {
        RecordBatch::try_new_with_options(
            schema.clone(),
            arrays,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(rows)),
        )
    } else {
        RecordBatch::try_new(schema.clone(), arrays)
    }
    .map_err(|e| invalid(format!("Parquet: {e}")))?;
    let properties = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, schema, Some(properties))
        .map_err(|e| invalid(format!("Parquet: {e}")))?;
    writer
        .write(&batch)
        .map_err(|e| invalid(format!("Parquet: {e}")))?;
    writer
        .close()
        .map_err(|e| invalid(format!("Parquet: {e}")))?;
    Ok(out)
}

/// The batch's file: its bytes, as the Python program builds them.
pub fn file_bytes(
    settings: &Settings,
    mut columns: Vec<mage_singer::pandas::Column>,
    rows: usize,
    properties: Option<&PyValue>,
) -> Result<Vec<u8>, SingerError> {
    if settings.program == Program::AmazonS3 {
        mage_singer::pandas::s3_conversions(
            &mut columns,
            properties,
            settings.column_header_format.as_deref(),
        )?;
    }
    match settings.file_type {
        FileType::Parquet => parquet_bytes(&columns, rows),
        FileType::Csv => Ok(mage_singer::pandas::csv(&columns, rows).into_bytes()),
    }
}

impl Writer for SingerObjects {
    fn reconnect(&mut self) -> Result<(), SingerError> {
        self.store = store(self.settings.program, &self.config, &self.settings.bucket)?;
        Ok(())
    }

    fn needs_replication_method(&self) -> bool {
        false
    }

    /// Records come with every digit for the exact columns (`exact_numbers`).
    fn exact_numbers(&self) -> bool {
        self.exact_numbers
    }

    fn take_warnings(&mut self) -> Vec<String> {
        std::mem::take(&mut self.warnings)
    }

    fn write(
        &mut self,
        stream: &StreamSchema,
        records: &dyn Records,
        _prepare: bool,
        _batch: u64,
    ) -> Result<u64, SingerError> {
        let rows = records.len();
        let properties = stream.schema.get("properties");
        let exact = self.exact_columns(stream);
        let columns = collect(records, properties, &exact)?;
        let bytes = file_bytes(&self.settings, columns, rows, properties)?;
        let key = self.key(&chrono::Utc::now())?;
        let path = Path::from(key.as_str());
        let store = self.store.clone();
        self.handle
            .block_on(async move { store.put(&path, PutPayload::from(bytes)).await })
            .map_err(|e| {
                SingerError::Retryable(format!(
                    "{}: writing {key}: {e}",
                    self.settings.program.label()
                ))
            })?;
        Ok(rows as u64)
    }
}

#[cfg(test)]
mod tests;
