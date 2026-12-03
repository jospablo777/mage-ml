//! A batch of Singer records as the frame the Python S3 and Google Cloud Storage destinations
//! write: `frame_from_records` (column order, nullable integers), pandas' type inference,
//! pyarrow's types for object columns, `parquet_frame` (text for what pyarrow cannot type),
//! the S3 program's date-time columns (`datetime_column`) and header case. Then the Arrow
//! arrays and pandas metadata of its Parquet file, and the text of its CSV file
//! (`nested_values_as_json(df).to_csv(index=False)`).
//!
//! `tests/golden/object_batches.json` holds what the Python functions give.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, Float64Builder, Int64Builder, LargeStringBuilder, StringBuilder,
    TimestampMicrosecondBuilder, UInt64Builder,
};
use arrow_array::{Array, ArrayRef, ListArray, NullArray, StructArray};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields};
use mage_singer::{PyValue, SingerError};

use super::iso::{self, Parsed};

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

/// pyarrow's type for an object column's values.
#[derive(Debug, Clone, PartialEq)]
pub enum Inferred {
    Null,
    Bool,
    Int,
    Float,
    Str,
    List(Box<Inferred>),
    Struct(Vec<(String, Inferred)>),
}

impl Inferred {
    fn of(value: &PyValue) -> Option<Inferred> {
        Some(match value {
            PyValue::Null => Inferred::Null,
            PyValue::Bool(_) => Inferred::Bool,
            PyValue::Int(digits) => {
                digits.parse::<i64>().ok()?;
                Inferred::Int
            }
            PyValue::Float(_) => Inferred::Float,
            PyValue::Str(_) => Inferred::Str,
            PyValue::Decimal(_) => return None,
            PyValue::List(items) => {
                let mut inner = Inferred::Null;
                for item in items {
                    inner = inner.unify(Inferred::of(item)?)?;
                }
                Inferred::List(Box::new(inner))
            }
            PyValue::Dict(fields) => {
                let mut out: Vec<(String, Inferred)> = Vec::with_capacity(fields.len());
                for (name, item) in fields {
                    out.push((name.clone(), Inferred::of(item)?));
                }
                Inferred::Struct(out)
            }
        })
    }

    /// Two values' types as one, as pyarrow unifies them; None when it cannot.
    fn unify(self, other: Inferred) -> Option<Inferred> {
        use Inferred::*;
        Some(match (self, other) {
            (Null, x) | (x, Null) => x,
            (Int, Float) | (Float, Int) => Float,
            (List(a), List(b)) => List(Box::new(a.unify(*b)?)),
            (Struct(mut a), Struct(b)) => {
                for (name, t) in b {
                    match a.iter().position(|(n, _)| *n == name) {
                        Some(i) => {
                            let current = std::mem::replace(&mut a[i].1, Null);
                            a[i].1 = current.unify(t)?;
                        }
                        None => a.push((name, t)),
                    }
                }
                Struct(a)
            }
            (a, b) if a == b => a,
            _ => return None,
        })
    }

    /// Whether Parquet can store it: a struct needs a field (I-691).
    fn writable(&self) -> bool {
        match self {
            Inferred::Struct(fields) => {
                !fields.is_empty() && fields.iter().all(|(_, t)| t.writable())
            }
            Inferred::List(inner) => inner.writable(),
            _ => true,
        }
    }

    fn arrow(&self) -> DataType {
        match self {
            Inferred::Null => DataType::Null,
            Inferred::Bool => DataType::Boolean,
            Inferred::Int => DataType::Int64,
            Inferred::Float => DataType::Float64,
            Inferred::Str => DataType::Utf8,
            Inferred::List(inner) => {
                DataType::List(Arc::new(Field::new("element", inner.arrow(), true)))
            }
            Inferred::Struct(fields) => DataType::Struct(Fields::from(
                fields
                    .iter()
                    .map(|(name, t)| Field::new(name, t.arrow(), true))
                    .collect::<Vec<_>>(),
            )),
        }
    }

    /// pyarrow's pandas "logical type" name.
    fn logical(&self) -> String {
        match self {
            Inferred::Null => "empty".into(),
            Inferred::Bool => "bool".into(),
            Inferred::Int => "int64".into(),
            Inferred::Float => "float64".into(),
            Inferred::Str => "unicode".into(),
            Inferred::List(inner) => format!("list[{}]", inner.logical()),
            Inferred::Struct(_) => "object".into(),
        }
    }
}

/// A column's values and pandas dtype.
#[derive(Debug, Clone, PartialEq)]
pub enum Data {
    /// pandas Int64 (frame_from_records' integer columns).
    NullableInt(Vec<Option<i64>>),
    /// numpy int64.
    Int(Vec<i64>),
    UInt(Vec<u64>),
    /// NaN is a null.
    Float(Vec<f64>),
    Bool(Vec<bool>),
    /// pandas str (large_string in Parquet).
    Text(Vec<Option<String>>),
    /// An object column: pyarrow's type for it, or None when it is written as text.
    Objects(Vec<Option<PyValue>>, Option<Inferred>),
    /// S3's date-time columns: in UTC when any value had an offset; pandas' unit.
    Dates(Vec<Option<Parsed>>, bool, &'static str),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    pub name: String,
    pub data: Data,
}

/// Python's int() of text, for the digits it shares with ASCII: whitespace around, a sign,
/// digits with single underscores between them. Different on purpose: other Unicode digits
/// are not read as numbers.
fn python_int(text: &str) -> Option<i64> {
    let t = text.trim();
    let (negative, digits) = match t.as_bytes().first()? {
        b'-' => (true, &t[1..]),
        b'+' => (false, &t[1..]),
        _ => (false, t),
    };
    if digits.is_empty()
        || digits.starts_with('_')
        || digits.ends_with('_')
        || digits.contains("__")
        || !digits.bytes().all(|b| b.is_ascii_digit() || b == b'_')
    {
        return None;
    }
    let clean: String = digits.chars().filter(|c| *c != '_').collect();
    let value: i128 = clean.parse().ok()?;
    i64::try_from(if negative { -value } else { value }).ok()
}

const TWO_63: f64 = 9_223_372_036_854_775_808.0;

/// pd.array(values, dtype='Int64'), or None where it raises.
fn nullable_ints(values: &[Option<PyValue>]) -> Option<Vec<Option<i64>>> {
    values
        .iter()
        .map(|value| match value {
            None => Some(None),
            Some(PyValue::Int(digits)) => digits.parse::<i64>().ok().map(Some),
            Some(PyValue::Float(f)) if f.is_nan() => Some(None),
            Some(PyValue::Float(f)) => {
                (f.fract() == 0.0 && *f >= -TWO_63 && *f < TWO_63).then_some(Some(*f as i64))
            }
            Some(PyValue::Bool(b)) => Some(Some(*b as i64)),
            Some(PyValue::Str(s)) => python_int(s).map(Some),
            _ => None,
        })
        .collect()
}

fn fits_i64(digits: &str) -> bool {
    digits.parse::<i64>().is_ok()
}

fn fits_u64(digits: &str) -> bool {
    digits.parse::<u64>().is_ok()
}

/// pyarrow's type of an object column (NaN floats are nulls, as from_pandas reads them).
fn object_type(values: &[Option<PyValue>]) -> Option<Inferred> {
    let mut t = Inferred::Null;
    for value in values.iter().flatten() {
        if matches!(value, PyValue::Float(f) if f.is_nan()) {
            continue;
        }
        t = t.unify(Inferred::of(value)?)?;
    }
    t.writable().then_some(t)
}

fn objects(values: Vec<Option<PyValue>>) -> Data {
    let t = object_type(&values);
    Data::Objects(values, t)
}

/// pandas' type for a column of Python values (lib.maybe_convert_objects).
fn pandas_infer(values: Vec<Option<PyValue>>) -> Data {
    let (mut ints, mut floats, mut bools, mut strs, mut others, mut nulls) = (0, 0, 0, 0, 0, 0);
    for value in &values {
        match value {
            None => nulls += 1,
            Some(PyValue::Int(_)) => ints += 1,
            Some(PyValue::Float(_)) => floats += 1,
            Some(PyValue::Bool(_)) => bools += 1,
            Some(PyValue::Str(_)) => strs += 1,
            Some(_) => others += 1,
        }
    }
    let present = values.len() - nulls;
    if present == 0 {
        return objects(values);
    }
    if strs == present {
        return Data::Text(
            values
                .into_iter()
                .map(|v| match v {
                    Some(PyValue::Str(s)) => Some(s),
                    _ => None,
                })
                .collect(),
        );
    }
    if bools == present {
        if nulls == 0 {
            return Data::Bool(
                values
                    .iter()
                    .map(|v| matches!(v, Some(PyValue::Bool(true))))
                    .collect(),
            );
        }
        return objects(values);
    }
    let digits = || {
        values.iter().filter_map(|v| match v {
            Some(PyValue::Int(d)) => Some(d.as_str()),
            _ => None,
        })
    };
    if ints == present {
        if digits().all(fits_i64) {
            if nulls == 0 {
                return Data::Int(
                    values
                        .iter()
                        .map(|v| match v {
                            Some(PyValue::Int(d)) => d.parse().unwrap_or_default(),
                            _ => 0,
                        })
                        .collect(),
                );
            }
            return floats_of(&values);
        }
        if nulls == 0 && digits().all(fits_u64) {
            return Data::UInt(
                values
                    .iter()
                    .map(|v| match v {
                        Some(PyValue::Int(d)) => d.parse().unwrap_or_default(),
                        _ => 0,
                    })
                    .collect(),
            );
        }
        return objects(values);
    }
    if ints + floats == present && others == 0 {
        if digits().all(|d| fits_i64(d) || fits_u64(d)) {
            return floats_of(&values);
        }
        return objects(values);
    }
    objects(values)
}

fn floats_of(values: &[Option<PyValue>]) -> Data {
    Data::Float(
        values
            .iter()
            .map(|v| match v {
                Some(PyValue::Int(d)) => d.parse::<f64>().unwrap_or(f64::NAN),
                Some(PyValue::Float(f)) => *f,
                _ => f64::NAN,
            })
            .collect(),
    )
}

/// The types a column's schema names (`type`, a string or a list).
fn schema_types(properties: Option<&PyValue>, name: &str) -> Vec<String> {
    match properties
        .and_then(|p| p.get(name))
        .and_then(|s| s.get("type"))
    {
        Some(PyValue::Str(one)) => vec![one.clone()],
        Some(PyValue::List(items)) => items
            .iter()
            .filter_map(|t| t.as_str().map(str::to_string))
            .collect(),
        _ => Vec::new(),
    }
}

/// frame_from_records' column for `name`.
fn column(name: &str, values: Vec<Option<PyValue>>, properties: Option<&PyValue>) -> Data {
    let types = schema_types(properties, name);
    let present: Vec<&PyValue> = values.iter().flatten().collect();
    let all_ints = !present.is_empty() && present.iter().all(|v| matches!(v, PyValue::Int(_)));
    let in_range = present.iter().all(|v| match v {
        PyValue::Int(d) => fits_i64(d),
        _ => true,
    });
    if in_range
        && (types.iter().any(|t| t == "integer") || (types.is_empty() && all_ints))
        && let Some(ints) = nullable_ints(&values)
    {
        return Data::NullableInt(ints);
    }
    // pandas made these floats, rounding them (I-690).
    if !in_range
        && present.len() < values.len()
        && !present.iter().any(|v| matches!(v, PyValue::Float(_)))
    {
        return objects(values);
    }
    pandas_infer(values)
}

/// Gathers a batch's records into columns, in the order their names first appear, one
/// record at a time (records are dropped as they are taken).
pub struct Collector {
    rows: usize,
    row: usize,
    names: Vec<String>,
    index: HashMap<String, usize>,
    cells: Vec<Vec<Option<PyValue>>>,
}

impl Collector {
    pub fn new(rows: usize) -> Collector {
        Collector {
            rows,
            row: 0,
            names: Vec::new(),
            index: HashMap::new(),
            cells: Vec::new(),
        }
    }

    pub fn push(&mut self, record: PyValue) {
        if let PyValue::Dict(fields) = record {
            for (name, value) in fields {
                let position = match self.index.get(&name) {
                    Some(position) => *position,
                    None => {
                        self.cells.push(vec![None; self.rows]);
                        self.names.push(name.clone());
                        self.index.insert(name, self.names.len() - 1);
                        self.names.len() - 1
                    }
                };
                self.cells[position][self.row] = (!value.is_null()).then_some(value);
            }
        }
        self.row += 1;
    }

    /// frame_from_records' columns.
    pub fn finish(self, properties: Option<&PyValue>) -> Vec<Column> {
        self.names
            .into_iter()
            .zip(self.cells)
            .map(|(name, values)| {
                let data = column(&name, values, properties);
                Column { name, data }
            })
            .collect()
    }
}

/// The records' columns, in the order their names first appear.
pub fn columns(records: Vec<PyValue>, properties: Option<&PyValue>) -> Vec<Column> {
    let mut collector = Collector::new(records.len());
    for record in records {
        collector.push(record);
    }
    collector.finish(properties)
}

/// The S3 program's date-time columns (`datetime_column`, I-689) and header case.
pub fn s3_conversions(
    columns: &mut [Column],
    properties: Option<&PyValue>,
    header_format: Option<&str>,
) -> Result<(), SingerError> {
    if let Some(PyValue::Dict(properties)) = properties {
        for (name, settings) in properties {
            if settings.get("format").and_then(PyValue::as_str) != Some("date-time") {
                continue;
            }
            let Some(column) = columns.iter_mut().find(|c| c.name == *name) else {
                continue;
            };
            column.data = dates(name, &column.data)?;
        }
    }
    match header_format {
        Some("lower") => columns
            .iter_mut()
            .for_each(|c| c.name = c.name.to_lowercase()),
        Some("upper") => columns
            .iter_mut()
            .for_each(|c| c.name = c.name.to_uppercase()),
        _ => {}
    }
    Ok(())
}

fn not_text(name: &str, value: &str) -> SingerError {
    invalid(format!("Column {name}: {value} is not ISO 8601 text."))
}

fn dates(name: &str, data: &Data) -> Result<Data, SingerError> {
    let texts: Vec<Option<&str>> = match data {
        Data::Text(values) => values.iter().map(|v| v.as_deref()).collect(),
        Data::Objects(values, _) => values
            .iter()
            .map(|v| match v {
                None => Ok(None),
                Some(PyValue::Str(s)) => Ok(Some(s.as_str())),
                Some(PyValue::Float(f)) if f.is_nan() => Ok(None),
                Some(other) => Err(not_text(name, &other.py_repr())),
            })
            .collect::<Result<_, _>>()?,
        Data::Float(values) => match values.iter().find(|f| !f.is_nan()) {
            Some(f) => return Err(not_text(name, &PyValue::Float(*f).py_repr())),
            None => vec![None; values.len()],
        },
        Data::NullableInt(values) => match values.iter().flatten().next() {
            Some(n) => return Err(not_text(name, &n.to_string())),
            None => vec![None; values.len()],
        },
        Data::Int(values) => return Err(not_text(name, &values[0].to_string())),
        Data::UInt(values) => return Err(not_text(name, &values[0].to_string())),
        Data::Bool(values) => {
            return Err(not_text(name, if values[0] { "True" } else { "False" }));
        }
        Data::Dates(..) => return Ok(data.clone()),
    };
    let mut parsed = Vec::with_capacity(texts.len());
    for text in texts {
        parsed.push(match text {
            None => None,
            Some(text) => iso::parse(text).map_err(|_| {
                invalid(format!(
                    "Column {name}: Time data {text} is not ISO8601 format."
                ))
            })?,
        });
    }
    let utc = parsed.iter().flatten().any(|p| p.offset_seconds.is_some());
    let any = parsed.iter().flatten().next().is_some();
    let nanos = parsed.iter().flatten().any(|p| p.nanosecond_unit);
    if nanos && let Some(p) = parsed.iter().flatten().find(|p| p.total_nanos().is_none()) {
        let _ = p;
        return Err(invalid(format!(
            "Column {name}: Out of bounds nanosecond timestamp."
        )));
    }
    let unit = if !any {
        "s"
    } else if nanos {
        "ns"
    } else {
        "us"
    };
    Ok(Data::Dates(parsed, utc, unit))
}

/// Text for a value pyarrow cannot type: JSON for dicts and lists, str() for the rest.
fn as_text(value: &PyValue) -> String {
    match value {
        PyValue::List(_) | PyValue::Dict(_) => value.dumps(),
        scalar => scalar.py_str_any(),
    }
}

fn build(t: &Inferred, values: &[Option<&PyValue>]) -> ArrayRef {
    match t {
        Inferred::Null => Arc::new(NullArray::new(values.len())),
        Inferred::Bool => {
            let mut b = BooleanBuilder::with_capacity(values.len());
            for v in values {
                match v {
                    Some(PyValue::Bool(x)) => b.append_value(*x),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        Inferred::Int => {
            let mut b = Int64Builder::with_capacity(values.len());
            for v in values {
                match v {
                    Some(PyValue::Int(d)) => b.append_option(d.parse::<i64>().ok()),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        Inferred::Float => {
            let mut b = Float64Builder::with_capacity(values.len());
            for v in values {
                match v {
                    Some(PyValue::Int(d)) => b.append_option(d.parse::<f64>().ok()),
                    Some(PyValue::Float(f)) => b.append_value(*f),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        Inferred::Str => {
            let mut b = StringBuilder::with_capacity(values.len(), values.len() * 8);
            for v in values {
                match v {
                    Some(PyValue::Str(s)) => b.append_value(s),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        Inferred::List(inner) => {
            let mut offsets = Vec::with_capacity(values.len() + 1);
            offsets.push(0i32);
            let mut children: Vec<Option<&PyValue>> = Vec::new();
            let mut valid = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    Some(PyValue::List(items)) => {
                        children.extend(items.iter().map(|i| (!i.is_null()).then_some(i)));
                        valid.push(true);
                    }
                    _ => valid.push(false),
                }
                offsets.push(children.len() as i32);
            }
            let field = Arc::new(Field::new("element", inner.arrow(), true));
            Arc::new(ListArray::new(
                field,
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                build(inner, &children),
                Some(NullBuffer::from(valid)),
            ))
        }
        Inferred::Struct(fields) => {
            let arrays: Vec<ArrayRef> = fields
                .iter()
                .map(|(name, t)| {
                    let child: Vec<Option<&PyValue>> = values
                        .iter()
                        .map(|v| match v {
                            Some(PyValue::Dict(_)) => {
                                v.and_then(|d| d.get(name)).filter(|x| !x.is_null())
                            }
                            _ => None,
                        })
                        .collect();
                    build(t, &child)
                })
                .collect();
            let arrow_fields = match t.arrow() {
                DataType::Struct(f) => f,
                _ => unreachable!(),
            };
            let valid: Vec<bool> = values
                .iter()
                .map(|v| matches!(v, Some(PyValue::Dict(_))))
                .collect();
            Arc::new(StructArray::new(
                arrow_fields,
                arrays,
                Some(NullBuffer::from(valid)),
            ))
        }
    }
}

impl Column {
    /// The column's Arrow field and array, as pyarrow writes it.
    pub fn arrow(&self) -> (Field, ArrayRef) {
        let (t, array): (DataType, ArrayRef) = match &self.data {
            Data::NullableInt(values) => (
                DataType::Int64,
                Arc::new(values.iter().copied().collect::<arrow_array::Int64Array>()),
            ),
            Data::Int(values) => (
                DataType::Int64,
                Arc::new(arrow_array::Int64Array::from(values.clone())),
            ),
            Data::UInt(values) => {
                let mut b = UInt64Builder::with_capacity(values.len());
                b.append_slice(values);
                (DataType::UInt64, Arc::new(b.finish()))
            }
            Data::Float(values) => (
                DataType::Float64,
                Arc::new(
                    values
                        .iter()
                        .map(|f| (!f.is_nan()).then_some(*f))
                        .collect::<arrow_array::Float64Array>(),
                ),
            ),
            Data::Bool(values) => (
                DataType::Boolean,
                Arc::new(arrow_array::BooleanArray::from(values.clone())),
            ),
            Data::Text(values) => {
                let mut b = LargeStringBuilder::with_capacity(values.len(), values.len() * 8);
                for v in values {
                    b.append_option(v.as_deref());
                }
                (DataType::LargeUtf8, Arc::new(b.finish()))
            }
            Data::Objects(values, Some(t)) => {
                let refs: Vec<Option<&PyValue>> = values
                    .iter()
                    .map(|v| {
                        v.as_ref()
                            .filter(|x| !matches!(x, PyValue::Float(f) if f.is_nan()))
                    })
                    .collect();
                (t.arrow(), build(t, &refs))
            }
            Data::Objects(values, None) => {
                let mut b = LargeStringBuilder::with_capacity(values.len(), values.len() * 8);
                for v in values {
                    match v {
                        Some(PyValue::Float(f)) if f.is_nan() => b.append_null(),
                        Some(v) => b.append_value(as_text(v)),
                        None => b.append_null(),
                    }
                }
                (DataType::LargeUtf8, Arc::new(b.finish()))
            }
            Data::Dates(values, utc, unit) => {
                let mut b = TimestampMicrosecondBuilder::with_capacity(values.len());
                for v in values {
                    b.append_option(v.map(|p| {
                        if *unit == "ns" {
                            // pyarrow truncates nanoseconds toward zero.
                            p.total_nanos().unwrap_or_default() / 1_000
                        } else {
                            p.floor_micros()
                        }
                    }));
                }
                let array = b.finish();
                let array = if *utc {
                    array.with_timezone("UTC")
                } else {
                    array
                };
                (array.data_type().clone(), Arc::new(array))
            }
        };
        (Field::new(&self.name, t, true), array)
    }

    /// pandas_type, numpy_type and metadata in pyarrow's pandas metadata.
    pub fn pandas_types(&self) -> (String, String, serde_json::Value) {
        let (pandas, numpy) = match &self.data {
            Data::NullableInt(_) => ("int64".to_string(), "Int64"),
            Data::Int(_) => ("int64".into(), "int64"),
            Data::UInt(_) => ("uint64".into(), "uint64"),
            Data::Float(_) => ("float64".into(), "float64"),
            Data::Bool(_) => ("bool".into(), "bool"),
            Data::Text(_) | Data::Objects(_, None) => ("object".into(), "str"),
            Data::Objects(_, Some(Inferred::Null)) => ("empty".into(), "object"),
            Data::Objects(_, Some(t)) => (t.logical(), "object"),
            Data::Dates(_, utc, unit) => {
                let numpy = format!("datetime64[{unit}]");
                return if *utc {
                    (
                        "datetimetz".into(),
                        numpy,
                        serde_json::json!({"timezone": "UTC"}),
                    )
                } else {
                    ("datetime".into(), numpy, serde_json::Value::Null)
                };
            }
        };
        (pandas, numpy.to_string(), serde_json::Value::Null)
    }

    /// Row `row`'s CSV cell, pandas' text of the value (empty for a null), into `out`.
    fn csv_cell(&self, row: usize, naive: &NaiveFormat, out: &mut String) {
        use std::fmt::Write;
        match &self.data {
            Data::NullableInt(values) => {
                if let Some(n) = values[row] {
                    let _ = write!(out, "{n}");
                }
            }
            Data::Int(values) => {
                let _ = write!(out, "{}", values[row]);
            }
            Data::UInt(values) => {
                let _ = write!(out, "{}", values[row]);
            }
            Data::Float(values) => {
                if !values[row].is_nan() {
                    out.push_str(&mage_singer::pyvalue::float_str(values[row]));
                }
            }
            Data::Bool(values) => out.push_str(if values[row] { "True" } else { "False" }),
            Data::Text(values) => out.push_str(values[row].as_deref().unwrap_or_default()),
            Data::Objects(values, _) => match &values[row] {
                None => {}
                Some(PyValue::Float(f)) if f.is_nan() => {}
                Some(PyValue::Str(s)) => out.push_str(s),
                Some(v) => out.push_str(&as_text(v)),
            },
            Data::Dates(values, utc, _) => {
                if let Some(p) = &values[row] {
                    if *utc {
                        timestamp_text(p, out);
                    } else {
                        naive_text(p, naive, out);
                    }
                }
            }
        }
    }
}

/// How pandas writes a naive date-time column to CSV: dates alone when every value is at
/// midnight, otherwise every value with the fraction digits the column needs.
#[derive(Default)]
struct NaiveFormat {
    dates_only: bool,
    digits: u8,
}

impl NaiveFormat {
    fn of(column: &Column) -> NaiveFormat {
        let Data::Dates(values, false, _) = &column.data else {
            return NaiveFormat::default();
        };
        let present = || values.iter().flatten();
        NaiveFormat {
            dates_only: present().all(|p| p.seconds.rem_euclid(86_400) == 0 && p.nanos == 0),
            digits: if present().all(|p| p.nanos == 0) {
                0
            } else if present().all(|p| p.nanos % 1_000_000 == 0) {
                3
            } else if present().all(|p| p.nanos % 1_000 == 0) {
                6
            } else {
                9
            },
        }
    }
}

fn civil(seconds: i64) -> (i64, u32, u32, u32, u32, u32) {
    let days = seconds.div_euclid(86_400);
    let rest = seconds.rem_euclid(86_400) as u32;
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = (if z >= 0 { z } else { z - 146_096 }) / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day, rest / 3600, rest / 60 % 60, rest % 60)
}

fn year_text(year: i64) -> String {
    if year < 0 {
        format!("-{:04}", -year)
    } else {
        format!("{year:04}")
    }
}

fn date_time_text(seconds: i64, out: &mut String) {
    use std::fmt::Write;
    let (y, mo, d, h, mi, s) = civil(seconds);
    let _ = write!(out, "{}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}", year_text(y));
}

/// str() of a pandas Timestamp in UTC: microseconds when there are any, nanoseconds when
/// there are those.
fn timestamp_text(p: &Parsed, out: &mut String) {
    use std::fmt::Write;
    date_time_text(p.seconds, out);
    if !p.nanos.is_multiple_of(1_000) {
        let _ = write!(out, ".{:09}", p.nanos);
    } else if p.nanos != 0 {
        let _ = write!(out, ".{:06}", p.nanos / 1_000);
    }
    out.push_str("+00:00");
}

fn naive_text(p: &Parsed, format: &NaiveFormat, out: &mut String) {
    use std::fmt::Write;
    if format.dates_only {
        let (y, mo, d, ..) = civil(p.seconds);
        let _ = write!(out, "{}-{mo:02}-{d:02}", year_text(y));
        return;
    }
    date_time_text(p.seconds, out);
    let _ = match format.digits {
        3 => write!(out, ".{:03}", p.nanos / 1_000_000),
        6 => write!(out, ".{:06}", p.nanos / 1_000),
        9 => write!(out, ".{:09}", p.nanos),
        _ => Ok(()),
    };
}

/// A CSV field as Python's csv module writes it (QUOTE_MINIMAL).
fn csv_field(text: &str, alone: bool, out: &mut String) {
    let quote = text.contains([',', '"', '\n', '\r']) || (alone && text.is_empty());
    if quote {
        out.push('"');
        for c in text.chars() {
            if c == '"' {
                out.push('"');
            }
            out.push(c);
        }
        out.push('"');
    } else {
        out.push_str(text);
    }
}

/// The batch's CSV file, as `nested_values_as_json(df).to_csv(index=False)` writes it.
pub fn csv(columns: &[Column], rows: usize) -> String {
    let mut out = String::new();
    let alone = columns.len() == 1;
    for (i, c) in columns.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        csv_field(&c.name, alone, &mut out);
    }
    out.push('\n');
    // Row by row, through one cell buffer: no column of texts is held.
    let formats: Vec<NaiveFormat> = columns.iter().map(NaiveFormat::of).collect();
    out.reserve(rows * columns.len() * 8);
    let mut cell = String::new();
    for row in 0..rows {
        for (i, column) in columns.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            cell.clear();
            column.csv_cell(row, &formats[i], &mut cell);
            csv_field(&cell, alone, &mut out);
        }
        out.push('\n');
    }
    out
}

/// pyarrow's pandas metadata for the frame (a RangeIndex of `rows`).
pub fn pandas_metadata(columns: &[Column], rows: usize) -> serde_json::Value {
    let described: Vec<serde_json::Value> = columns
        .iter()
        .map(|c| {
            let (pandas, numpy, metadata) = c.pandas_types();
            serde_json::json!({
                "name": c.name, "field_name": c.name, "pandas_type": pandas,
                "numpy_type": numpy, "metadata": metadata,
            })
        })
        .collect();
    serde_json::json!({
        "index_columns": [{"kind": "range", "name": null, "start": 0, "stop": rows, "step": 1}],
        "column_indexes": [{
            "name": null, "field_name": null, "pandas_type": "unicode", "numpy_type": "str",
            "metadata": {"encoding": "UTF-8"},
        }],
        "columns": described,
        "attributes": {},
        "creator": {"library": "mage-service", "version": env!("CARGO_PKG_VERSION")},
        "pandas_version": "3.0.6",
    })
}
