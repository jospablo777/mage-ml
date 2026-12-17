//! The Delta Lake Singer destinations (ADR-0050): what `destinations/delta_lake_s3` and
//! `destinations/delta_lake_azure` write, through the engine's Singer driver
//! ([`mage_singer::destination`]).
//!
//! Columns take the stream schema's types, in its order, as `records_to_table` builds them:
//! integer to long, number to double, boolean, and the rest text (dicts and lists as
//! `json.dumps`, other values as `str()`). A value of another type fails the batch, as
//! pyarrow refuses it. Writes follow `write_deltalake` as the Python program calls it:
//!
//! - a new table takes the batch's columns and the stream's `partition_keys`;
//! - an append adds the columns the table lacks, after its own (on a partitioned table the
//!   partition columns then move behind the data columns, as delta-rs merges), and casts
//!   values to the table's types as arrow casts them; a double into a long column is
//!   refused;
//! - `mode: overwrite` replaces the table on a stream's first batch of the sync, taking the
//!   batch's columns; with `partition_keys` it replaces each partition the first time a
//!   batch has rows in it, and the batch's columns must then be the table's.
//!
//! Different on purpose: a batch is one commit (Python made one for the replaced partitions
//! and one for the rest), and the commit sets an application transaction
//! (`mageml.singer.<stream>`) whose version names the run and the batch, so a batch tried
//! again after its commit landed (the reply lost) is not written twice.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use deltalake::arrow::array::{
    Array, ArrayRef, AsArray, BooleanBuilder, Decimal128Builder, Float64Builder, Int64Builder,
    StringBuilder,
};
use deltalake::arrow::compute::{CastOptions, cast_with_options, concat_batches};
use deltalake::arrow::datatypes::{DataType as ArrowType, Field, Schema, SchemaRef};
use deltalake::arrow::record_batch::RecordBatch;
use deltalake::arrow::util::display::FormatOptions;
use deltalake::kernel::engine::arrow_conversion::{TryIntoArrow, TryIntoKernel};
use deltalake::kernel::transaction::{CommitBuilder, CommitProperties, TransactionError};
use deltalake::kernel::{Action, MetadataExt, StructType, Transaction, new_metadata};
use deltalake::protocol::{DeltaOperation, SaveMode};
use deltalake::writer::{DeltaWriter, RecordBatchWriter};
use deltalake::{DeltaTable, DeltaTableError, ObjectStore, Path};
use futures::StreamExt;
use mage_singer::destination::{Records, StreamSchema, Writer};
use mage_singer::{PyValue, SingerError};
use tokio::runtime::Handle;

/// Records per decoding task.
const CHUNK: usize = 4096;
const APP_PREFIX: &str = "mageml.singer.";

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

/// A delta-rs failure: storage out of reach and lost commit races are tried again.
fn delta_error(doing: &str, error: &DeltaTableError) -> SingerError {
    let message = format!("Delta Lake: {doing}: {error}");
    match error {
        DeltaTableError::ObjectStore { .. }
        | DeltaTableError::Io { .. }
        | DeltaTableError::VersionAlreadyExists(_)
        | DeltaTableError::Transaction {
            source:
                TransactionError::MaxCommitAttempts(_)
                | TransactionError::ObjectStore { .. }
                | TransactionError::CommitConflict(_)
                | TransactionError::VersionAlreadyExists(_),
        } => SingerError::Retryable(message),
        _ => SingerError::Invalid(message),
    }
}

/// Where the table is and how to reach it.
#[derive(Debug, Clone, PartialEq)]
pub struct Place {
    pub uri: url::Url,
    pub storage: HashMap<String, String>,
    /// Remove what is under the table when it has no Delta log, as the S3 program does.
    pub clears_without_log: bool,
}

fn text(config: &PyValue, key: &str, program: &str) -> Result<String, SingerError> {
    match config.get(key) {
        Some(PyValue::Str(s)) => Ok(s.clone()),
        Some(value) if !value.is_null() => Ok(value.py_str_any()),
        _ => Err(invalid(format!(
            "The {program} destination needs {key} in its config."
        ))),
    }
}

/// Python's posixpath.join.
fn posix_join(parts: &[&str]) -> String {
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

fn table_url(uri: &str) -> Result<url::Url, SingerError> {
    crate::table::register_stores();
    deltalake::ensure_table_uri(uri).map_err(|e| invalid(format!("Delta table {uri}: {e}")))
}

impl Place {
    /// `delta_lake_s3`: <s3://bucket/object_key_path/table>, with the program's options.
    pub fn s3(config: &PyValue) -> Result<Place, SingerError> {
        let program = "Delta Lake S3";
        let bucket = text(config, "bucket", program)?;
        let key_path = text(config, "object_key_path", program)?;
        let table = text(config, "table", program)?;
        let region = match config.get("aws_region") {
            Some(PyValue::Str(region)) => region.clone(),
            _ => "us-west-2".to_string(),
        };
        let mut storage = HashMap::from([
            (
                "AWS_ACCESS_KEY_ID".to_string(),
                text(config, "aws_access_key_id", program)?,
            ),
            ("AWS_REGION".to_string(), region),
            ("AWS_S3_ALLOW_UNSAFE_RENAME".to_string(), "true".to_string()),
            (
                "AWS_SECRET_ACCESS_KEY".to_string(),
                text(config, "aws_secret_access_key", program)?,
            ),
        ]);
        if let Some(PyValue::Str(endpoint)) = config.get("aws_endpoint")
            && !endpoint.is_empty()
        {
            storage.insert("AWS_ENDPOINT_URL".into(), endpoint.clone());
            if endpoint.starts_with("http://") {
                storage.insert("AWS_ALLOW_HTTP".into(), "true".into());
            }
        }
        let uri = posix_join(&[&format!("s3://{bucket}"), &key_path, &table]);
        Ok(Place {
            uri: table_url(&uri)?,
            storage,
            clears_without_log: true,
        })
    }

    /// `delta_lake_azure`: the config's `table_uri`, with the account's name and key.
    pub fn azure(config: &PyValue) -> Result<Place, SingerError> {
        let program = "Delta Lake Azure";
        let uri = text(config, "table_uri", program)?;
        let storage = HashMap::from([
            (
                "azure_storage_account_name".to_string(),
                text(config, "account_name", program)?,
            ),
            (
                "azure_storage_access_key".to_string(),
                text(config, "access_key", program)?,
            ),
        ]);
        Ok(Place {
            uri: table_url(&uri)?,
            storage,
            clears_without_log: false,
        })
    }

    /// A folder, for tests.
    pub fn folder(path: &std::path::Path) -> Result<Place, SingerError> {
        Ok(Place {
            uri: table_url(&path.display().to_string())?,
            storage: HashMap::new(),
            clears_without_log: false,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Long,
    Double,
    /// A number column the table already has as `decimal(precision, scale)` (L-213).
    Decimal(u8, i8),
    Boolean,
    Text,
}

/// A type or a list of them; a single type is one type (I-685: `list()` split it into letters).
fn listed(value: Option<&PyValue>, into: &mut Vec<Option<String>>) {
    match value {
        Some(PyValue::Str(one)) => into.push(Some(one.clone())),
        Some(PyValue::List(items)) => {
            into.extend(items.iter().map(|t| t.as_str().map(str::to_string)));
        }
        _ => {}
    }
}

/// `arrow_type`: the first type that is not null, from `type` then `anyOf`.
fn kind(properties: &PyValue) -> Kind {
    let mut types = Vec::new();
    listed(properties.get("type"), &mut types);
    if let Some(PyValue::List(any_of)) = properties.get("anyOf") {
        for item in any_of {
            listed(item.get("type"), &mut types);
        }
    }
    match types
        .iter()
        .find(|t| t.as_deref() != Some("null"))
        .and_then(|t| t.as_deref())
    {
        Some("integer") => Kind::Long,
        Some("number") => Kind::Double,
        Some("boolean") => Kind::Boolean,
        _ => Kind::Text,
    }
}

fn arrow_type(kind: Kind) -> ArrowType {
    match kind {
        Kind::Long => ArrowType::Int64,
        Kind::Double => ArrowType::Float64,
        Kind::Decimal(precision, scale) => ArrowType::Decimal128(precision, scale),
        Kind::Boolean => ArrowType::Boolean,
        Kind::Text => ArrowType::Utf8,
    }
}

/// The stream's columns with the table's decimal columns: a number goes into a
/// `decimal(p, s)` column from its digits (L-213). Through a double, `1234567890123456.78`
/// was stored as `.80` and `9999999999999999.99` failed the batch.
fn with_table_types(columns: Vec<(String, Kind)>, table: Option<&Schema>) -> Vec<(String, Kind)> {
    let Some(table) = table else {
        return columns;
    };
    columns
        .into_iter()
        .map(|(name, kind)| {
            let decimal = match (kind, table.field_with_name(&name).map(Field::data_type)) {
                (Kind::Double, Ok(ArrowType::Decimal128(precision, scale))) => {
                    Some(Kind::Decimal(*precision, *scale))
                }
                _ => None,
            };
            (name, decimal.unwrap_or(kind))
        })
        .collect()
}

/// `text`, a number's digits as JSON writes them (`-1.5e3`), at `scale`: rounded half away
/// from zero, as a double was cast; None when it is not a number or does not fit
/// `precision` digits.
fn scaled(text: &str, precision: u8, scale: i8) -> Option<i128> {
    let (negative, unsigned) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(at) => (&unsigned[..at], unsigned[at + 1..].parse::<i64>().ok()?),
        None => (unsigned, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if whole.len() + fraction.len() == 0
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let digits = format!("{whole}{fraction}");
    let digits = digits.trim_start_matches('0');
    // The value is digits * 10^shift at the column's scale.
    let fraction_len = i64::try_from(fraction.len()).ok()?;
    let shift = exponent - fraction_len + i64::from(scale);
    let magnitude: i128 = if digits.is_empty() {
        0
    } else if shift >= 0 {
        if i64::try_from(digits.len()).ok()? + shift > i64::from(precision) {
            return None;
        }
        let shift = u32::try_from(shift).ok()?;
        digits
            .parse::<i128>()
            .ok()?
            .checked_mul(10_i128.checked_pow(shift)?)?
    } else {
        let dropped = usize::try_from(-shift).unwrap_or(usize::MAX);
        if dropped > digits.len() {
            0
        } else {
            let (kept, rest) = digits.split_at(digits.len() - dropped);
            let kept = if kept.is_empty() {
                0
            } else {
                kept.parse::<i128>().ok()?
            };
            kept + i128::from(rest.as_bytes()[0] >= b'5')
        }
    };
    if magnitude >= 10_i128.checked_pow(u32::from(precision))? {
        return None;
    }
    Some(if negative { -magnitude } else { magnitude })
}

/// The stream's columns: (name, kind), in the schema's order.
fn columns(stream: &StreamSchema) -> Vec<(String, Kind)> {
    stream
        .schema
        .get("properties")
        .and_then(PyValue::as_dict)
        .map(|properties| {
            properties
                .iter()
                .map(|(name, settings)| (name.clone(), kind(settings)))
                .collect()
        })
        .unwrap_or_default()
}

fn python_type(value: &PyValue) -> &'static str {
    match value {
        PyValue::Null => "NoneType",
        PyValue::Bool(_) => "bool",
        PyValue::Int(_) => "int",
        PyValue::Float(_) => "float",
        PyValue::Decimal(_) => "Decimal",
        PyValue::Str(_) => "str",
        PyValue::List(_) => "list",
        PyValue::Dict(_) => "dict",
    }
}

fn refused(column: &str, value: &PyValue, arrow: &str) -> SingerError {
    invalid(format!(
        "Column {column}: could not convert {} with type {}: tried to convert to {arrow}.",
        value.py_repr(),
        python_type(value)
    ))
}

/// 2**53: the integers a double holds exactly.
const EXACT: i128 = 1 << 53;

enum Builder {
    Long(Int64Builder),
    Double(Float64Builder),
    Decimal(Decimal128Builder, u8, i8),
    Boolean(BooleanBuilder),
    Text(StringBuilder),
}

impl Builder {
    fn new(kind: Kind, capacity: usize) -> Builder {
        match kind {
            Kind::Long => Builder::Long(Int64Builder::with_capacity(capacity)),
            Kind::Double => Builder::Double(Float64Builder::with_capacity(capacity)),
            Kind::Decimal(precision, scale) => Builder::Decimal(
                Decimal128Builder::with_capacity(capacity)
                    .with_precision_and_scale(precision, scale)
                    .expect("a table's decimal type"),
                precision,
                scale,
            ),
            Kind::Boolean => Builder::Boolean(BooleanBuilder::with_capacity(capacity)),
            Kind::Text => Builder::Text(StringBuilder::with_capacity(capacity, capacity * 16)),
        }
    }

    /// One value, as pyarrow converts it to the column's type.
    fn push(&mut self, column: &str, value: Option<&PyValue>) -> Result<(), SingerError> {
        let value = match value {
            None | Some(PyValue::Null) => {
                match self {
                    Builder::Long(b) => b.append_null(),
                    Builder::Double(b) => b.append_null(),
                    Builder::Decimal(b, ..) => b.append_null(),
                    Builder::Boolean(b) => b.append_null(),
                    Builder::Text(b) => b.append_null(),
                }
                return Ok(());
            }
            Some(value) => value,
        };
        // A number read with every digit (exact_numbers) is, outside a decimal column, the
        // double Python's json reads.
        let float;
        let value = match (&*self, value) {
            (Builder::Decimal(..) | Builder::Text(_), _) => value,
            (_, PyValue::Decimal(digits)) => {
                float = PyValue::Float(
                    digits
                        .parse()
                        .map_err(|_| refused(column, value, "double"))?,
                );
                &float
            }
            _ => value,
        };
        match (self, value) {
            (Builder::Long(b), PyValue::Int(digits)) => {
                b.append_value(digits.parse::<i64>().map_err(|_| {
                    invalid(format!(
                        "Column {column}: {digits} is too large for a long column."
                    ))
                })?);
            }
            (Builder::Long(b), PyValue::Float(f)) => {
                if f.is_finite() && f.fract() != 0.0 {
                    // I-683: pyarrow wrote 2.5 as 2.
                    return Err(invalid(format!(
                        "Column {column} is an integer column; {} is not an integer.",
                        value.py_repr()
                    )));
                }
                if !f.is_finite() || *f < i64::MIN as f64 || *f >= -(i64::MIN as f64) {
                    return Err(refused(column, value, "int64"));
                }
                b.append_value(mage_num::f64_to_i64(*f));
            }
            (Builder::Long(_), PyValue::Bool(_)) => {
                return Err(invalid(format!(
                    "Column {column}: expected integer, got bool."
                )));
            }
            (Builder::Long(_), _) => return Err(refused(column, value, "int64")),
            (Builder::Double(b), PyValue::Float(f)) => b.append_value(*f),
            (Builder::Double(b), PyValue::Bool(v)) => b.append_value(if *v { 1.0 } else { 0.0 }),
            (Builder::Double(b), PyValue::Int(digits)) => match digits.parse::<i128>() {
                Ok(n) if (-EXACT..=EXACT).contains(&n) => b.append_value(n as f64),
                Ok(n) if i64::try_from(n).is_ok() => {
                    return Err(invalid(format!(
                        "Column {column}: integer value {n} is outside of the range exactly \
                         representable by a double."
                    )));
                }
                _ => {
                    return Err(invalid(format!(
                        "Column {column}: {digits} is too large to fit int64."
                    )));
                }
            },
            (Builder::Double(_), _) => return Err(refused(column, value, "double")),
            (Builder::Decimal(b, precision, scale), _) => {
                let text = match value {
                    PyValue::Decimal(digits) | PyValue::Int(digits) => digits.clone(),
                    PyValue::Float(f) if f.is_finite() => format!("{f}"),
                    PyValue::Bool(v) => u8::from(*v).to_string(),
                    _ => {
                        return Err(refused(
                            column,
                            value,
                            &format!("decimal128({precision}, {scale})"),
                        ));
                    }
                };
                let scaled = scaled(&text, *precision, *scale).ok_or_else(|| {
                    invalid(format!(
                        "Column {column}: {} does not fit the table's decimal({precision}, \
                         {scale}).",
                        value.py_str_any()
                    ))
                })?;
                b.append_value(scaled);
            }
            (Builder::Boolean(b), PyValue::Bool(v)) => b.append_value(*v),
            (Builder::Boolean(_), _) => return Err(refused(column, value, "boolean")),
            (Builder::Text(b), PyValue::Str(s)) => b.append_value(s),
            (Builder::Text(b), PyValue::List(_) | PyValue::Dict(_)) => {
                b.append_value(value.dumps());
            }
            (Builder::Text(b), scalar) => b.append_value(scalar.py_str_any()),
        }
        Ok(())
    }

    fn finish(self) -> ArrayRef {
        match self {
            Builder::Long(mut b) => Arc::new(b.finish()),
            Builder::Double(mut b) => Arc::new(b.finish()),
            Builder::Decimal(mut b, ..) => Arc::new(b.finish()),
            Builder::Boolean(mut b) => Arc::new(b.finish()),
            Builder::Text(mut b) => Arc::new(b.finish()),
        }
    }
}

fn decode(
    records: &dyn Records,
    start: usize,
    end: usize,
    columns: &[(String, Kind)],
    schema: &SchemaRef,
) -> Result<RecordBatch, SingerError> {
    let mut builders: Vec<Builder> = columns
        .iter()
        .map(|(_, kind)| Builder::new(*kind, end - start))
        .collect();
    for index in start..end {
        let record = records.record(index)?;
        for (builder, (name, _)) in builders.iter_mut().zip(columns) {
            builder.push(name, record.get(name))?;
        }
    }
    let arrays = builders.into_iter().map(Builder::finish).collect();
    RecordBatch::try_new(schema.clone(), arrays).map_err(|e| invalid(format!("Delta Lake: {e}")))
}

/// The error Python reports: it builds column by column, so the first column with a bad
/// value, at its first bad value.
fn first_error(records: &dyn Records, columns: &[(String, Kind)]) -> SingerError {
    for (name, kind) in columns {
        let mut builder = Builder::new(*kind, 0);
        for index in 0..records.len() {
            let record = match records.record(index) {
                Ok(record) => record,
                Err(error) => return error,
            };
            if let Err(error) = builder.push(name, record.get(name)) {
                return error;
            }
        }
    }
    invalid("Delta Lake: a record failed")
}

/// The batch's records as one Arrow batch with the stream's columns, decoded on up to 8
/// threads.
fn table_of(records: &dyn Records, columns: &[(String, Kind)]) -> Result<RecordBatch, SingerError> {
    let schema: SchemaRef = Arc::new(Schema::new(
        columns
            .iter()
            .map(|(name, kind)| Field::new(name, arrow_type(*kind), true))
            .collect::<Vec<_>>(),
    ));
    let chunks = records.len().div_ceil(CHUNK);
    let workers = std::thread::available_parallelism()
        .map_or(4, std::num::NonZero::get)
        .clamp(1, 8)
        .min(chunks.max(1));
    let failed = AtomicBool::new(false);
    let mut done: Vec<(usize, Result<RecordBatch, SingerError>)> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|worker| {
                let (failed, schema) = (&failed, &schema);
                scope.spawn(move || {
                    let mut out = Vec::new();
                    for chunk in (worker..chunks).step_by(workers) {
                        if failed.load(Ordering::Relaxed) {
                            break;
                        }
                        let start = chunk * CHUNK;
                        let end = (start + CHUNK).min(records.len());
                        let decoded = decode(records, start, end, columns, schema);
                        if decoded.is_err() {
                            failed.store(true, Ordering::Relaxed);
                        }
                        out.push((chunk, decoded));
                    }
                    out
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().expect("a decoder panicked"))
            .collect()
    });
    if failed.load(Ordering::Relaxed) {
        return Err(first_error(records, columns));
    }
    done.sort_by_key(|(chunk, _)| *chunk);
    let batches = done
        .into_iter()
        .map(|(_, batch)| batch)
        .collect::<Result<Vec<_>, _>>()?;
    concat_batches(&schema, &batches).map_err(|e| invalid(format!("Delta Lake: {e}")))
}

/// The table's columns; None before its first commit.
fn table_schema(table: &DeltaTable) -> Result<Option<Schema>, SingerError> {
    if table.version().is_none() {
        return Ok(None);
    }
    let snapshot = table
        .snapshot()
        .map_err(|e| delta_error("reading the table", &e))?;
    let schema = snapshot
        .metadata()
        .parse_schema()
        .map_err(|e| invalid(format!("Delta Lake: reading the table's schema: {e}")))?;
    (&schema)
        .try_into_arrow()
        .map(Some)
        .map_err(|e| invalid(format!("Delta Lake: {e}")))
}

fn cast_options() -> CastOptions<'static> {
    CastOptions {
        safe: false,
        format_options: FormatOptions::default(),
    }
}

fn is_integer(t: &ArrowType) -> bool {
    matches!(
        t,
        ArrowType::Int8 | ArrowType::Int16 | ArrowType::Int32 | ArrowType::Int64
    )
}

/// `batch` with `schema`'s columns, in its order: values cast to its types as arrow casts
/// them, and columns the batch lacks as nulls.
fn conform(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch, SingerError> {
    let mut arrays = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let array = match batch.column_by_name(field.name()) {
            None => deltalake::arrow::array::new_null_array(field.data_type(), batch.num_rows()),
            Some(array) if array.data_type() == field.data_type() => array.clone(),
            Some(array) => cast_with_options(array, field.data_type(), &cast_options())
                .map_err(|e| invalid(format!("Delta Lake: column {}: {e}", field.name())))?,
        };
        arrays.push(array);
    }
    RecordBatch::try_new(schema.clone(), arrays).map_err(|e| invalid(format!("Delta Lake: {e}")))
}

/// The table's columns with the batch's new ones, as `schema_mode='merge'` makes them: the
/// table's first (on a partitioned table, the data columns, then the partition columns),
/// then the new ones in the batch's order. A double into an integer column is refused.
/// None when the table already has every column.
fn merged(
    table: &Schema,
    batch: &Schema,
    partitions: &[String],
) -> Result<Option<SchemaRef>, SingerError> {
    let mut new = Vec::new();
    for field in batch.fields() {
        match table.field_with_name(field.name()) {
            Ok(existing) => {
                if field.data_type() == &ArrowType::Float64 && is_integer(existing.data_type()) {
                    return Err(invalid(format!(
                        "Schema error: Cannot merge field {} from {} to {}",
                        field.name(),
                        field.data_type(),
                        existing.data_type()
                    )));
                }
            }
            Err(_) => new.push(field.clone()),
        }
    }
    if new.is_empty() {
        return Ok(None);
    }
    let is_partition = |f: &Arc<Field>| partitions.iter().any(|p| p == f.name());
    let mut fields: Vec<Arc<Field>> = table
        .fields()
        .iter()
        .filter(|f| !is_partition(f))
        .cloned()
        .collect();
    fields.extend(table.fields().iter().filter(|f| is_partition(f)).cloned());
    fields.extend(new);
    Ok(Some(Arc::new(Schema::new(fields))))
}

/// Partition values as Delta writes them in its log (text; None for null).
fn partition_keys(
    batch: &RecordBatch,
    keys: &[String],
) -> Result<Vec<Vec<Option<String>>>, SingerError> {
    let mut texts = Vec::with_capacity(keys.len());
    for key in keys {
        let column = batch
            .column_by_name(key)
            .ok_or_else(|| invalid(format!("Delta Lake: partition key {key} is not a column.")))?;
        let text = cast_with_options(column, &ArrowType::Utf8, &cast_options())
            .map_err(|e| invalid(format!("Delta Lake: partition key {key}: {e}")))?;
        texts.push(text);
    }
    Ok((0..batch.num_rows())
        .map(|row| {
            texts
                .iter()
                .map(|t| {
                    let t = t.as_string::<i32>();
                    t.is_valid(row).then(|| t.value(row).to_string())
                })
                .collect()
        })
        .collect())
}

/// The predicate Python passes to `write_deltalake` for these partitions.
fn predicate(batch: &RecordBatch, keys: &[String], rows: &[Vec<Option<String>>]) -> String {
    let quoted: Vec<bool> = keys
        .iter()
        .map(|k| {
            batch.column_by_name(k).is_some_and(|c| {
                !matches!(
                    c.data_type(),
                    ArrowType::Int64
                        | ArrowType::Float64
                        | ArrowType::Decimal128(..)
                        | ArrowType::Boolean
                )
            })
        })
        .collect();
    let mut seen = HashSet::new();
    let mut conditions = Vec::new();
    for row in rows {
        if !seen.insert(row) {
            continue;
        }
        let parts: Vec<String> = keys
            .iter()
            .zip(row)
            .zip(&quoted)
            .map(|((key, value), quoted)| match value {
                None => format!("\"{key}\" IS NULL"),
                Some(v) if *quoted => format!("\"{key}\" = '{}'", v.replace('\'', "''")),
                Some(v) => format!("\"{key}\" = {v}"),
            })
            .collect();
        conditions.push(format!("({})", parts.join(" AND ")));
    }
    conditions.join(" OR ")
}

/// What the sync replaced so far, per stream: in overwrite mode only a stream's first write
/// (or a partition's) replaces data.
#[derive(Default)]
struct Overwritten {
    table: bool,
    partitions: HashSet<Vec<Option<String>>>,
}

pub struct SingerDelta {
    handle: Handle,
    place: Place,
    overwrite: bool,
    /// The run's part of each batch's transaction version.
    run: i64,
    overwritten: HashMap<String, Overwritten>,
}

impl SingerDelta {
    pub fn new(handle: Handle, place: Place, config: &PyValue) -> SingerDelta {
        let overwrite = matches!(config.get("mode"), Some(PyValue::Str(m)) if m == "overwrite");
        let millis = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
        SingerDelta {
            handle,
            place,
            overwrite,
            run: millis.saturating_mul(1_000_000),
            overwritten: HashMap::new(),
        }
    }

    pub fn s3(handle: Handle, config: &PyValue) -> Result<SingerDelta, SingerError> {
        Ok(SingerDelta::new(handle, Place::s3(config)?, config))
    }

    pub fn azure(handle: Handle, config: &PyValue) -> Result<SingerDelta, SingerError> {
        Ok(SingerDelta::new(handle, Place::azure(config)?, config))
    }

    async fn load(&self) -> Result<DeltaTable, SingerError> {
        DeltaTable::try_from_url_with_storage_options(
            self.place.uri.clone(),
            self.place.storage.clone(),
        )
        .await
        .map_err(|e| delta_error("opening the table", &e))
    }

    /// `--test_connection`: the bucket or container answers with these credentials.
    pub fn check(&self) -> Result<(), SingerError> {
        self.handle.block_on(async {
            let table = self.load().await?;
            let store = table.log_store().object_store(None);
            store
                .list_with_delimiter(None)
                .await
                .map(|_| ())
                .map_err(|e| SingerError::Retryable(format!("Delta Lake: {e}")))
        })
    }

    /// The S3 program's `check_and_create_delta_log`: a table location without a Delta log is
    /// emptied of what an earlier write left there.
    async fn clear_without_log(&self, table: &DeltaTable) -> Result<(), SingerError> {
        let store = table.log_store().object_store(None);
        let storage = |e: deltalake::ObjectStoreError| {
            SingerError::Retryable(format!("Delta Lake: listing the table's objects: {e}"))
        };
        let log = Path::from("_delta_log");
        if store
            .list(Some(&log))
            .next()
            .await
            .transpose()
            .map_err(storage)?
            .is_some()
        {
            return Ok(());
        }
        let objects: Vec<_> = store
            .list(None)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<_, _>>()
            .map_err(storage)?;
        let paths = futures::stream::iter(objects.into_iter().map(|o| Ok(o.location))).boxed();
        store
            .delete_stream(paths)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .map_err(storage)?;
        Ok(())
    }

    /// The table to write a batch to, after `clear_without_log`.
    async fn ready_table(&self) -> Result<DeltaTable, SingerError> {
        let table = self.load().await?;
        if self.place.clears_without_log {
            self.clear_without_log(&table).await?;
            return self.load().await;
        }
        Ok(table)
    }

    async fn write_batch(
        &mut self,
        mut table: DeltaTable,
        stream: &str,
        batch: RecordBatch,
        keys: &[String],
        number: u64,
    ) -> Result<u64, SingerError> {
        let rows = batch.num_rows() as u64;
        let app_id = format!("{APP_PREFIX}{stream}");
        let version = self.run.saturating_add(number.cast_signed());
        let row_keys = if keys.is_empty() {
            Vec::new()
        } else {
            partition_keys(&batch, keys)?
        };
        // Which rows replace data: all of them on the table's first overwrite, or those of
        // partitions not yet replaced.
        let (replace_table, new_partitions) = {
            let done = self.overwritten.entry(stream.to_string()).or_default();
            if !self.overwrite {
                (false, Vec::new())
            } else if keys.is_empty() {
                (!done.table, Vec::new())
            } else {
                let mut fresh = Vec::new();
                let mut seen = HashSet::new();
                for key in &row_keys {
                    if !done.partitions.contains(key) && seen.insert(key.clone()) {
                        fresh.push(key.clone());
                    }
                }
                (false, fresh)
            }
        };

        if table.version().is_none() {
            self.create(&mut table, &batch, keys, &app_id, version)
                .await?;
        } else {
            let snapshot = table
                .snapshot()
                .map_err(|e| delta_error("reading the table", &e))?;
            if snapshot
                .transaction_version(table.log_store().as_ref(), &app_id)
                .await
                .map_err(|e| delta_error("reading the table's transactions", &e))?
                == Some(version)
            {
                // Written before a failure that hid it: not again.
            } else {
                self.update(
                    &mut table,
                    &batch,
                    keys,
                    replace_table,
                    &new_partitions,
                    &app_id,
                    version,
                )
                .await?;
            }
        }
        let done = self.overwritten.entry(stream.to_string()).or_default();
        if self.overwrite {
            if keys.is_empty() {
                done.table = true;
            } else {
                done.partitions.extend(row_keys);
            }
        }
        Ok(rows)
    }

    async fn create(
        &self,
        table: &mut DeltaTable,
        batch: &RecordBatch,
        keys: &[String],
        app_id: &str,
        version: i64,
    ) -> Result<(), SingerError> {
        let schema = batch.schema();
        let adds = self.data_files(&schema, keys, batch).await?;
        let kernel: StructType = schema
            .as_ref()
            .try_into_kernel()
            .map_err(|e| invalid(format!("Delta Lake: {e}")))?;
        let mut actions: Vec<Action> = adds.into_iter().map(Action::Add).collect();
        actions.push(Action::Txn(Transaction::new(app_id, version)));
        let mut create = table
            .create()
            .with_columns(kernel.fields().cloned())
            .with_actions(actions);
        if !keys.is_empty() {
            create = create.with_partition_columns(keys.to_vec());
        }
        match create.await {
            Ok(created) => {
                *table = created;
                Ok(())
            }
            Err(error) => {
                if self.load().await?.version().is_some() {
                    Err(SingerError::Retryable(format!(
                        "Delta Lake: another writer created the table first ({error})"
                    )))
                } else {
                    Err(delta_error("creating the table", &error))
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn update(
        &self,
        table: &mut DeltaTable,
        batch: &RecordBatch,
        keys: &[String],
        replace_table: bool,
        new_partitions: &[Vec<Option<String>>],
        app_id: &str,
        version: i64,
    ) -> Result<(), SingerError> {
        let snapshot = table
            .snapshot()
            .map_err(|e| delta_error("reading the table", &e))?
            .clone();
        let metadata = snapshot.metadata().clone();
        let table_partitions = metadata.partition_columns().to_vec();
        if !keys.is_empty() && keys != table_partitions.as_slice() {
            return Err(invalid(format!(
                "Delta Lake: the table is partitioned by {table_partitions:?}, the stream's \
                 partition_keys are {keys:?}."
            )));
        }
        let current: Schema = (&metadata
            .parse_schema()
            .map_err(|e| invalid(format!("Delta Lake: reading the table's schema: {e}")))?)
            .try_into_arrow()
            .map_err(|e| invalid(format!("Delta Lake: {e}")))?;
        let current = Arc::new(current);
        let mut actions = Vec::new();
        let partitions = if keys.is_empty() {
            table_partitions.clone()
        } else {
            keys.to_vec()
        };
        let (schema, mode, predicate_text) = if replace_table {
            // schema_mode='overwrite': the batch's columns.
            let schema = batch.schema();
            if schema != current || partitions != table_partitions {
                let kernel: StructType = schema
                    .as_ref()
                    .try_into_kernel()
                    .map_err(|e| invalid(format!("Delta Lake: {e}")))?;
                let replaced = new_metadata(
                    &kernel,
                    partitions.clone(),
                    metadata.configuration().clone(),
                )
                .and_then(|m| m.with_table_id(metadata.id().to_string()))
                .map_err(|e| invalid(format!("Delta Lake: replacing the schema: {e}")))?;
                actions.push(Action::Metadata(replaced));
            }
            for file in snapshot.log_data().iter() {
                actions.push(Action::Remove(file.remove_action(true)));
            }
            (schema, SaveMode::Overwrite, None)
        } else if !new_partitions.is_empty() {
            // Partitions replaced: the batch's columns are the table's (schema_mode None).
            let batch_schema = batch.schema();
            if batch_schema.fields().len() != current.fields().len() {
                return Err(invalid(format!(
                    "Delta Lake: Cannot cast schema, number of fields does not match: {} vs {}",
                    batch_schema.fields().len(),
                    current.fields().len()
                )));
            }
            if let Some(missing) = current
                .fields()
                .iter()
                .find(|f| batch_schema.field_with_name(f.name()).is_err())
            {
                return Err(invalid(format!(
                    "Delta Lake: the table has column {}, which the batch lacks.",
                    missing.name()
                )));
            }
            let wanted: HashSet<&Vec<Option<String>>> = new_partitions.iter().collect();
            for file in snapshot.log_data().iter() {
                let values = file.partition_values_map();
                let key: Vec<Option<String>> = keys
                    .iter()
                    .map(|k| values.get(k).cloned().flatten())
                    .collect();
                if wanted.contains(&key) {
                    actions.push(Action::Remove(file.remove_action(true)));
                }
            }
            let fresh: Vec<Vec<Option<String>>> = new_partitions.to_vec();
            (
                current.clone(),
                SaveMode::Overwrite,
                Some(predicate(batch, keys, &fresh)),
            )
        } else {
            // schema_mode='merge'.
            match merged(&current, &batch.schema(), &table_partitions)? {
                Some(schema) => {
                    let kernel: StructType = schema
                        .as_ref()
                        .try_into_kernel()
                        .map_err(|e| invalid(format!("Delta Lake: {e}")))?;
                    let evolved = metadata
                        .clone()
                        .with_schema(&kernel)
                        .map_err(|e| invalid(format!("Delta Lake: adding columns: {e}")))?;
                    actions.push(Action::Metadata(evolved));
                    (schema, SaveMode::Append, None)
                }
                None => (current.clone(), SaveMode::Append, None),
            }
        };
        let conformed = conform(batch, &schema)?;
        let adds = self.data_files(&schema, &partitions, &conformed).await?;
        actions.extend(adds.into_iter().map(Action::Add));
        let properties = CommitProperties::default()
            .with_application_transactions(vec![Transaction::new(app_id, version)]);
        let finalized = CommitBuilder::from(properties)
            .with_actions(actions)
            .build(
                Some(&snapshot),
                table.log_store(),
                DeltaOperation::Write {
                    mode,
                    partition_by: (!partitions.is_empty()).then(|| partitions.clone()),
                    predicate: predicate_text,
                },
            )
            .await
            .map_err(|e| delta_error("committing", &e))?;
        table.state = Some(finalized.snapshot());
        Ok(())
    }

    /// The batch as Parquet data files of a table with `schema` and `partitions`; not part
    /// of the table until a commit adds them.
    async fn data_files(
        &self,
        schema: &SchemaRef,
        partitions: &[String],
        batch: &RecordBatch,
    ) -> Result<Vec<deltalake::kernel::Add>, SingerError> {
        let mut writer = RecordBatchWriter::try_new(
            self.place.uri.as_str(),
            schema.clone(),
            (!partitions.is_empty()).then(|| partitions.to_vec()),
            Some(self.place.storage.clone()),
        )
        .map_err(|e| delta_error("preparing a write", &e))?;
        writer
            .write(batch.clone())
            .await
            .map_err(|e| delta_error("writing data files", &e))?;
        writer
            .flush()
            .await
            .map_err(|e| delta_error("writing data files", &e))
    }
}

impl Writer for SingerDelta {
    fn needs_replication_method(&self) -> bool {
        false
    }

    /// Numbers come with every digit, for the table's decimal columns (L-213).
    fn exact_numbers(&self) -> bool {
        true
    }

    fn write(
        &mut self,
        stream: &StreamSchema,
        records: &dyn Records,
        _prepare: bool,
        batch: u64,
    ) -> Result<u64, SingerError> {
        let handle = self.handle.clone();
        let table = handle.block_on(self.ready_table())?;
        let current = table_schema(&table)?;
        let columns = with_table_types(columns(stream), current.as_ref());
        let records = table_of(records, &columns)?;
        let keys = stream.partition_keys.clone();
        handle.block_on(self.write_batch(table, &stream.name, records, &keys, batch))
    }
}

#[cfg(test)]
#[path = "singer_destination/tests.rs"]
mod tests;
