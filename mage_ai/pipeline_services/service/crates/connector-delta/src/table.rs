//! A Delta table's settings, and opening, making, writing and committing to it.

use std::collections::{BTreeMap, HashMap};

use deltalake::arrow::datatypes::{DataType as ArrowType, SchemaRef, TimeUnit};
use deltalake::arrow::record_batch::RecordBatch;
use deltalake::kernel::transaction::{CommitBuilder, CommitProperties, TransactionError};
use deltalake::kernel::{Action, Add, DataType, PrimitiveType, StructField, Transaction};
use deltalake::protocol::{DeltaOperation, SaveMode};
use deltalake::writer::{DeltaWriter, RecordBatchWriter};
use deltalake::{DeltaTable, DeltaTableError};
use mage_stream_ports::{ConnectorError, times};
use serde_json::Value;

pub(crate) fn fatal(message: impl Into<String>) -> ConnectorError {
    ConnectorError::fatal(message)
}

/// A delta-rs error as the stream treats it: storage that cannot be reached and a commit
/// that lost a race are tried again; the rest stops the stream with the reason.
pub(crate) fn classify(doing: &str, error: &DeltaTableError) -> ConnectorError {
    let message = format!("Delta: {doing}: {error}");
    match error {
        DeltaTableError::ObjectStore { .. }
        | DeltaTableError::Io { .. }
        | DeltaTableError::VersionAlreadyExists(_)
        | DeltaTableError::Transaction {
            source: TransactionError::MaxCommitAttempts(_) | TransactionError::ObjectStore { .. },
        } => ConnectorError::retryable(message),
        _ => ConnectorError::fatal(message),
    }
}

/// Whether a commit was refused because another commit since its snapshot set one of its
/// application transactions: another instance writes those partitions now.
pub(crate) fn lost_partitions(error: &DeltaTableError) -> bool {
    matches!(
        error,
        DeltaTableError::Transaction {
            source: TransactionError::CommitConflict(
                deltalake::kernel::transaction::CommitConflictError::ConcurrentTransaction
            ),
        }
    )
}

/// The S3, Google Cloud Storage and Azure stores. delta-rs registers them from constructors,
/// which a linker may leave out of a binary; registering again only replaces them.
pub(crate) fn register_stores() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        deltalake::aws::register_handlers(None);
        deltalake::gcp::register_handlers(None);
        deltalake::azure::register_handlers(None);
    });
}

#[derive(Clone)]
pub(crate) struct Settings {
    pub uri: url::Url,
    pub storage: HashMap<String, String>,
    pub create: bool,
    pub columns: BTreeMap<String, String>,
    pub partition_by: Vec<String>,
    /// `rescued_data_column`: fields the table lacks and values it refuses go there.
    pub rescue: Option<String>,
    /// `schema_evolution: add_columns`: a field the table lacks becomes a column.
    pub add_columns: bool,
    /// `timestamp_unit`: what a number in a date or timestamp column counts.
    pub timestamp_unit: Option<times::Unit>,
}

impl Settings {
    pub fn new(config: &Value) -> Result<Settings, ConnectorError> {
        register_stores();
        let table = config
            .get("table")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .ok_or_else(|| {
                fatal(
                    "Delta settings need table: where the table is, such as \
                     s3://lake/events, gs://lake/events, abfss://container@account.dfs.core.windows.net/events \
                     or a folder.",
                )
            })?;
        let uri = deltalake::ensure_table_uri(table)
            .map_err(|e| fatal(format!("Delta table {table}: {e}")))?;
        let mut storage = HashMap::new();
        match config.get("storage_options") {
            None | Some(Value::Null) => {}
            Some(Value::Object(options)) => {
                for (key, value) in options {
                    let text = match value {
                        Value::String(s) => s.clone(),
                        Value::Number(n) => n.to_string(),
                        Value::Bool(b) => b.to_string(),
                        Value::Null => continue,
                        _ => {
                            return Err(fatal(format!("Delta storage option {key} is not text.")));
                        }
                    };
                    storage.insert(key.clone(), text);
                }
            }
            Some(_) => {
                return Err(fatal(
                    "Delta storage_options: a map of option to value, such as \
                     {AWS_REGION: us-east-1}.",
                ));
            }
        }
        let columns: BTreeMap<String, String> = match config.get("columns") {
            None | Some(Value::Null) => BTreeMap::new(),
            Some(Value::Object(columns)) => columns
                .iter()
                .map(|(name, t)| match t.as_str() {
                    Some(t) => Ok((name.clone(), t.trim().to_string())),
                    None => Err(fatal(format!("Delta column {name}: its type is text."))),
                })
                .collect::<Result<_, _>>()?,
            Some(_) => return Err(fatal("Delta columns: a map of column to type.")),
        };
        for (name, t) in &columns {
            data_type(name, t)?;
        }
        let partition_by = match config.get("partition_by") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::String(one)) => vec![one.trim().to_string()],
            Some(Value::Array(items)) => items
                .iter()
                .map(|v| {
                    v.as_str().map(|s| s.trim().to_string()).ok_or_else(|| {
                        fatal("Delta partition_by: a list of column names, such as [day].")
                    })
                })
                .collect::<Result<_, _>>()?,
            Some(_) => {
                return Err(fatal(
                    "Delta partition_by: a list of column names, such as [day].",
                ));
            }
        };
        if let Some(call) = partition_by.iter().find(|p| p.contains('(')) {
            return Err(fatal(format!(
                "Delta partition_by {call}: Delta partitions by a column's values; write the \
                 value to partition by (a day, a bucket) as a column of the messages."
            )));
        }
        Ok(Settings {
            uri,
            storage,
            create: config
                .get("create_table")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            columns,
            partition_by,
            rescue: mage_stream_ports::rescue::setting(config, "Delta")?,
            timestamp_unit: times::setting(config, "Delta")?,
            add_columns: match config.get("schema_evolution").and_then(Value::as_str) {
                None | Some("none") => false,
                Some("add_columns") => true,
                Some(other) => {
                    return Err(fatal(format!(
                        "Delta schema_evolution is add_columns or none, not {other}."
                    )));
                }
            },
        })
    }

    /// Where the table is (its URL holds no credentials: they are in `storage_options`).
    pub fn label(&self) -> String {
        self.uri.as_str().trim_end_matches('/').to_string()
    }

    /// The table, loaded, or unloaded (no version) when it does not exist yet.
    pub async fn load(&self) -> Result<DeltaTable, ConnectorError> {
        DeltaTable::try_from_url_with_storage_options(self.uri.clone(), self.storage.clone())
            .await
            .map_err(|e| classify("opening the table", &e))
    }
}

/// A declared column type: Delta's names, and the aliases the Iceberg sink takes.
pub(crate) fn data_type(column: &str, text: &str) -> Result<DataType, ConnectorError> {
    let lower = text.to_ascii_lowercase();
    let primitive = match lower.as_str() {
        "long" | "bigint" | "integer" => PrimitiveType::Long,
        "int" => PrimitiveType::Integer,
        "short" | "smallint" => PrimitiveType::Short,
        "double" => PrimitiveType::Double,
        "float" => PrimitiveType::Float,
        "string" | "text" | "varchar" => PrimitiveType::String,
        "boolean" | "bool" => PrimitiveType::Boolean,
        "date" => PrimitiveType::Date,
        "timestamp" | "timestamptz" => PrimitiveType::Timestamp,
        "binary" => PrimitiveType::Binary,
        other => {
            let decimal = other
                .strip_prefix("decimal(")
                .and_then(|rest| rest.strip_suffix(')'))
                .and_then(|inner| {
                    let (p, s) = inner.split_once(',')?;
                    Some((p.trim().parse::<u8>().ok()?, s.trim().parse::<u8>().ok()?))
                });
            match decimal {
                Some((precision, scale)) => {
                    return DataType::decimal(precision, scale)
                        .map_err(|e| fatal(format!("Delta column {column}: {text}: {e}")));
                }
                None => {
                    return Err(fatal(format!(
                        "Delta column {column}: {text} is not a type; use long, int, double, \
                         float, string, boolean, date, timestamp, binary, or decimal(10, 2)."
                    )));
                }
            }
        }
    };
    Ok(DataType::Primitive(primitive))
}

/// The table at `settings`, made from `first` (the first messages) when it does not exist
/// and `create_table` is on.
pub(crate) async fn open(
    settings: &Settings,
    first: &[Vec<u8>],
) -> Result<DeltaTable, ConnectorError> {
    let table = settings.load().await?;
    if table.version().is_some() {
        if let Some(column) = &settings.rescue {
            let schema = table
                .snapshot()
                .map_err(|e| classify("reading the table", &e))?
                .schema()
                .clone();
            if schema.field(column).is_none() {
                return Err(fatal(format!(
                    "Delta table {} has no column {column} for rescued data: add it as a \
                     string column, or name another in rescued_data_column.",
                    settings.label()
                )));
            }
        }
        return Ok(table);
    }
    if !settings.create {
        return Err(fatal(format!(
            "Delta table {} does not exist; create it, or set create_table: true to create it \
             from the first messages.",
            settings.label()
        )));
    }
    let fields = inferred_columns(settings, first)?;
    for column in &settings.partition_by {
        if !fields.iter().any(|f| f.name() == column) {
            return Err(fatal(format!(
                "Delta partition_by {column}: the first messages have no {column}; give its \
                 type under columns."
            )));
        }
    }
    let mut create = table.create().with_columns(fields);
    if !settings.partition_by.is_empty() {
        create = create.with_partition_columns(settings.partition_by.clone());
    }
    match create.await {
        Ok(table) => Ok(table),
        Err(error) => {
            // Another instance made it first.
            let table = settings.load().await?;
            if table.version().is_some() {
                Ok(table)
            } else {
                Err(classify("creating the table", &error))
            }
        }
    }
}

/// A JSON object's fields in the order they are written: the table's columns follow the
/// messages' order.
struct Fields(Vec<(String, Value)>);

impl<'de> serde::Deserialize<'de> for Fields {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Fields, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Fields;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Fields, A::Error> {
                let mut fields = Vec::new();
                while let Some(entry) = map.next_entry()? {
                    fields.push(entry);
                }
                Ok(Fields(fields))
            }
        }
        deserializer.deserialize_map(Visitor)
    }
}

/// Columns from the messages: integers as long, other numbers as double, text, booleans;
/// lists and objects as their JSON text; `columns` overrides any of them, and adds those the
/// messages lack. Every column is nullable.
/// The fields of the messages with the type their values ask for: integers long, other
/// numbers double, booleans, text for the rest (lists and objects as their JSON text); a
/// field of nulls only is left out.
fn kinds(values: &[Vec<u8>]) -> Result<Vec<(String, PrimitiveType)>, ConnectorError> {
    let mut seen: Vec<(String, PrimitiveType)> = Vec::new();
    for value in values {
        let Fields(object) = serde_json::from_slice(value)
            .map_err(|_| fatal("Delta: a message is not a JSON object; tables take objects."))?;
        for (name, v) in object {
            let t = match v {
                Value::Bool(_) => PrimitiveType::Boolean,
                Value::Number(n) if n.is_i64() || n.is_u64() => PrimitiveType::Long,
                Value::Number(_) => PrimitiveType::Double,
                Value::Null => continue,
                _ => PrimitiveType::String,
            };
            match seen.iter_mut().find(|(n, _)| *n == name) {
                None => seen.push((name, t)),
                Some((_, known)) if *known == t => {}
                Some((_, known))
                    if matches!((&*known, &t), (PrimitiveType::Long, PrimitiveType::Double)) =>
                {
                    *known = PrimitiveType::Double;
                }
                Some((_, known))
                    if matches!((&*known, &t), (PrimitiveType::Double, PrimitiveType::Long)) => {}
                Some((_, known)) => *known = PrimitiveType::String,
            }
        }
    }
    Ok(seen)
}

/// The columns to add for the messages' fields the table does not have (`schema_evolution:
/// add_columns`), typed as a new table's would be.
pub(crate) fn new_columns(
    settings: &Settings,
    table: &SchemaRef,
    values: &[Vec<u8>],
) -> Result<Vec<StructField>, ConnectorError> {
    kinds(values)?
        .into_iter()
        .filter(|(name, _)| table.field_with_name(name).is_err())
        .map(|(name, t)| {
            let t = match settings.columns.get(&name) {
                Some(declared) => data_type(&name, declared)?,
                None => DataType::Primitive(t),
            };
            Ok(StructField::new(name, t, true))
        })
        .collect()
}

fn inferred_columns(
    settings: &Settings,
    first: &[Vec<u8>],
) -> Result<Vec<StructField>, ConnectorError> {
    let mut seen = kinds(first)?;
    for name in settings.columns.keys().chain(settings.rescue.iter()) {
        if !seen.iter().any(|(n, _)| n == name) {
            seen.push((name.clone(), PrimitiveType::String));
        }
    }
    if seen.is_empty() {
        return Err(fatal(
            "Delta: the first messages have no fields to make the table's columns of.",
        ));
    }
    seen.into_iter()
        .map(|(name, t)| {
            let t = match settings.columns.get(&name) {
                Some(declared) => data_type(&name, declared)?,
                None => DataType::Primitive(t),
            };
            Ok(StructField::new(name, t, true))
        })
        .collect()
}

/// The messages as one batch of `schema`'s columns, with rescue (`rescued_data_column`):
/// fields the table does not have, and values the decoder refuses, moved into that column
/// as JSON. Each message, then each field, is decoded alone only when the batch is refused.
pub(crate) fn decode_rescuing(
    schema: &SchemaRef,
    values: &[Vec<u8>],
    rescue: Option<&str>,
    unit: Option<times::Unit>,
) -> Result<RecordBatch, ConnectorError> {
    use mage_stream_ports::rescue;
    let Some(column) = rescue else {
        return decode(schema, values, unit);
    };
    let known: std::collections::HashSet<&str> =
        schema.fields().iter().map(|f| f.name().as_str()).collect();
    let mut kept: Vec<Vec<u8>> = Vec::with_capacity(values.len());
    for value in values {
        let unknown = rescue::rescue(value, column, "Delta", |name, value| {
            !known.contains(name) && !value.is_null()
        })?;
        kept.push(unknown.unwrap_or_else(|| value.clone()));
    }
    if let Ok(batch) = decode(schema, &kept, unit) {
        return Ok(batch);
    }
    for value in &mut kept {
        if decode(schema, std::slice::from_ref(value), unit).is_ok() {
            continue;
        }
        let refused = |name: &str, field: &Value| -> bool {
            let Some(arrow) = schema.field_with_name(name).ok() else {
                return false;
            };
            let alone = std::sync::Arc::new(deltalake::arrow::datatypes::Schema::new(vec![
                arrow.clone().with_nullable(true),
            ]));
            let mut one = serde_json::Map::new();
            one.insert(name.to_string(), field.clone());
            let text = serde_json::to_vec(&one).unwrap_or_default();
            decode(&alone, &[text], unit).is_err()
        };
        if let Some(moved) = rescue::rescue(value, column, "Delta", refused)? {
            *value = moved;
        }
    }
    decode(schema, &kept, unit)
}

/// The messages (JSON objects) as one batch of `schema`'s columns: fields the table does not
/// have are left out, columns a message does not have are null, and a list or an object in a
/// text column is written as its JSON text.
pub(crate) fn decode(
    schema: &SchemaRef,
    values: &[Vec<u8>],
    unit: Option<times::Unit>,
) -> Result<RecordBatch, ConnectorError> {
    let time_columns = time_columns(schema);
    let text_columns: Vec<&str> = schema
        .fields()
        .iter()
        .filter(|f| {
            matches!(
                f.data_type(),
                ArrowType::Utf8 | ArrowType::LargeUtf8 | ArrowType::Utf8View
            )
        })
        .map(|f| f.name().as_str())
        .collect();
    let mut decoder = arrow_json::ReaderBuilder::new(schema.clone())
        .with_batch_size(values.len().max(1))
        .with_coerce_primitive(true)
        .build_decoder()
        .map_err(|e| {
            fatal(format!(
                "Delta: the table has a column MageML cannot write from JSON: {e}"
            ))
        })?;
    let mut text = Vec::with_capacity(values.iter().map(|v| v.len() + 1).sum());
    for value in values {
        let timed = times::in_column_units(value, &time_columns, unit, "Delta")?;
        let value = timed.as_deref().unwrap_or(value);
        match nested_as_text(&text_columns, value)? {
            Some(rewritten) => text.extend_from_slice(&rewritten),
            None => text.extend_from_slice(value),
        }
        text.push(b'\n');
    }
    let mut rest = &text[..];
    while !rest.is_empty() {
        let read = decoder
            .decode(rest)
            .map_err(|e| fatal(format!("Delta: a message does not fit the table: {e}")))?;
        if read == 0 {
            break;
        }
        rest = &rest[read..];
    }
    decoder
        .flush()
        .map_err(|e| fatal(format!("Delta: a message does not fit the table: {e}")))?
        .ok_or_else(|| fatal("Delta: no rows decoded"))
}

/// The table's date and timestamp columns.
fn time_columns(schema: &SchemaRef) -> Vec<times::TimeColumn> {
    schema
        .fields()
        .iter()
        .filter_map(|field| {
            let step_nanos = match field.data_type() {
                ArrowType::Date32 => times::DAY_NANOS,
                ArrowType::Timestamp(unit, _) => match unit {
                    TimeUnit::Second => 1_000_000_000,
                    TimeUnit::Millisecond => 1_000_000,
                    TimeUnit::Microsecond => 1_000,
                    TimeUnit::Nanosecond => 1,
                },
                _ => return None,
            };
            Some(times::TimeColumn {
                name: field.name().clone(),
                step_nanos,
            })
        })
        .collect()
}

/// The message with the lists and objects of its text columns as their JSON text; None when
/// it has none (most messages: only those with a nested value are parsed).
fn nested_as_text(text_columns: &[&str], value: &[u8]) -> Result<Option<Vec<u8>>, ConnectorError> {
    let nested = value.iter().filter(|b| matches!(b, b'{' | b'[')).count() > 1;
    if !nested || text_columns.is_empty() {
        return Ok(None);
    }
    let mut object: serde_json::Map<String, Value> = serde_json::from_slice(value)
        .map_err(|_| fatal("Delta: a message is not a JSON object; tables take objects."))?;
    let mut changed = false;
    for name in text_columns {
        if let Some(v) = object.get_mut(*name)
            && (v.is_array() || v.is_object())
        {
            *v = Value::String(v.to_string());
            changed = true;
        }
    }
    if !changed {
        return Ok(None);
    }
    serde_json::to_vec(&object)
        .map(Some)
        .map_err(|e| fatal(format!("Delta: {e}")))
}

/// A writer for the table as it is now: its columns and partitions, made without holding the
/// table while the files are written.
pub(crate) fn writer(table: &DeltaTable) -> Result<RecordBatchWriter, ConnectorError> {
    RecordBatchWriter::for_table(table).map_err(|e| classify("preparing a write", &e))
}

/// The messages as Parquet data files of the table, one per partition they have rows in; the
/// files are not part of the table until a commit adds them.
pub(crate) async fn write(
    mut writer: RecordBatchWriter,
    values: &[Vec<u8>],
    settings: &Settings,
) -> Result<Vec<Add>, ConnectorError> {
    let batch = decode_rescuing(
        &writer.arrow_schema(),
        values,
        settings.rescue.as_deref(),
        settings.timestamp_unit,
    )?;
    writer
        .write(batch)
        .await
        .map_err(|e| classify("writing data files", &e))?;
    writer
        .flush()
        .await
        .map_err(|e| classify("writing data files", &e))
}

/// Appends `adds` in one commit, with `metadata` in its commit info and `transactions` (the
/// stream's positions) set in the same commit. The table is the newer version after.
pub(crate) async fn commit(
    table: &mut DeltaTable,
    adds: Vec<Add>,
    transactions: Vec<Transaction>,
    metadata: Vec<(String, Value)>,
) -> Result<(), DeltaTableError> {
    let snapshot = table.snapshot()?.clone();
    let partition_columns = snapshot.metadata().partition_columns().to_vec();
    let properties = CommitProperties::default()
        .with_metadata(metadata)
        .with_application_transactions(transactions);
    let finalized = CommitBuilder::from(properties)
        .with_actions(adds.into_iter().map(Action::Add).collect())
        .build(
            Some(&snapshot),
            table.log_store(),
            DeltaOperation::Write {
                mode: SaveMode::Append,
                partition_by: (!partition_columns.is_empty()).then_some(partition_columns),
                predicate: None,
            },
        )
        .await?;
    table.state = Some(finalized.snapshot());
    Ok(())
}

/// The version kept for an application transaction (a stream partition's next position).
pub(crate) async fn transaction_version(
    table: &DeltaTable,
    app_id: &str,
) -> Result<Option<i64>, ConnectorError> {
    if table.version().is_none() {
        return Ok(None);
    }
    let snapshot = table
        .snapshot()
        .map_err(|e| classify("reading the table", &e))?;
    snapshot
        .transaction_version(table.log_store().as_ref(), app_id)
        .await
        .map_err(|e| classify("reading the stream's positions", &e))
}
