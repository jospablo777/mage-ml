//! A batch of Singer records as the frame MageML's Python S3 and Google Cloud Storage
//! destinations wrote (they were removed once the engine's matched them): their
//! `frame_from_records` (column order, nullable integers), pandas' type inference, pyarrow's
//! types for object columns, their `parquet_frame` (text for what pyarrow cannot type), the
//! S3 program's date-time columns (`datetime_column`) and header case. Then the pandas
//! metadata of its Parquet file, the text of its CSV file
//! (`nested_values_as_json(df).to_csv(index=False`)), and the sources' sample data
//! (`df.to_json(date_format='iso', date_unit='us'`)).
//!
//! connector-objectstore's `tests/golden` holds what those Python functions gave, recorded
//! while they existed; it is the specification now.

use std::collections::HashMap;
use std::fmt::Write as _;

use crate::{PyValue, SingerError};

use crate::iso::{self, Parsed};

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
        use Inferred::{Float, Int, List, Null, Struct};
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
    /// pandas Int64 (`frame_from_records`' integer columns).
    NullableInt(Vec<Option<i64>>),
    /// numpy int64.
    Int(Vec<i64>),
    UInt(Vec<u64>),
    /// NaN is a null.
    Float(Vec<f64>),
    Bool(Vec<bool>),
    /// pandas str (`large_string` in Parquet).
    Text(Vec<Option<String>>),
    /// An object column: pyarrow's type for it, or None when it is written as text.
    Objects(Vec<Option<PyValue>>, Option<Inferred>),
    /// S3's date-time columns: in UTC when any value had an offset; pandas' unit.
    Dates(Vec<Option<Parsed>>, bool, &'static str),
    /// An exact column with a declared scale: values times 10^scale, written as
    /// decimal128(38, scale) (pandas Decimal objects).
    Decimal(Vec<Option<i128>>, u8),
}

/// How an exact column (`"format": "decimal"`) of an object store's file is written: with
/// its scale as a decimal, as text without one, or as a float (`exact_numbers: false`, or a
/// dataset whose files have the column as a double).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Exact {
    Decimal(u8),
    Text,
    Float,
}

/// The exact columns of a stream and how each is written; others are not exact.
pub type ExactColumns = HashMap<String, Exact>;

/// A column's exact form from its schema: Decimal with `multipleOf` 10^-s (discovery's
/// declared scale), Text without one. None for a column that is not exact.
pub fn exact_form(property: &PyValue) -> Option<Exact> {
    if property.get("format").and_then(PyValue::as_str) != Some(crate::schema::FORMAT_EXACT_NUMBER)
    {
        return None;
    }
    let scale = match property.get("multipleOf") {
        Some(PyValue::Int(one)) if one == "1" => Some(0),
        Some(PyValue::Float(step)) => {
            let text = crate::pyvalue::float_str(*step);
            text.strip_prefix("1e-")
                .and_then(|s| s.parse::<u8>().ok())
                .or_else(|| {
                    let fraction = text.strip_prefix("0.")?;
                    let zeros = fraction.len().checked_sub(1)?;
                    (fraction == format!("{}1", "0".repeat(zeros)))
                        .then(|| u8::try_from(zeros + 1).ok())
                        .flatten()
                })
        }
        _ => None,
    };
    Some(
        scale
            .filter(|s| *s <= 38)
            .map_or(Exact::Text, Exact::Decimal),
    )
}

/// A number's text without a float in between: the digits a record carried.
fn exact_text(value: &PyValue) -> String {
    match value {
        PyValue::Int(digits) | PyValue::Decimal(digits) => digits.clone(),
        PyValue::Float(f) => crate::pyvalue::float_str(*f),
        other => as_text(other),
    }
}

/// A number times 10^scale, rounded half away from zero past the scale; None when it has
/// more digits than decimal128 holds, or is no number.
pub fn scaled_value(text: &str, scale: u8) -> Option<i128> {
    let text = text.trim();
    let (negative, unsigned) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i32>().ok()?),
        None => (unsigned, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if whole.is_empty() && fraction.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let digits = format!("{whole}{fraction}");
    // The value is digits × 10^shift once scaled.
    let shift = exponent - i32::try_from(fraction.len()).ok()? + i32::from(scale);
    let digits = digits.trim_start_matches('0');
    let (kept, round_up) = if shift >= 0 {
        (
            format!("{digits}{}", "0".repeat(usize::try_from(shift).ok()?)),
            false,
        )
    } else {
        let cut = usize::try_from(-shift).ok()?;
        if cut > digits.len() {
            // Below half of the scale's last digit: 0.
            (String::new(), false)
        } else {
            let (head, tail) = digits.split_at(digits.len() - cut);
            (
                head.to_string(),
                tail.as_bytes().first().is_some_and(|d| *d >= b'5'),
            )
        }
    };
    let kept = kept.trim_start_matches('0');
    if kept.len() > 38 {
        return None;
    }
    let mut n: i128 = if kept.is_empty() {
        0
    } else {
        kept.parse().ok()?
    };
    if round_up {
        n += 1;
    }
    if n.unsigned_abs() >= 10u128.pow(38) {
        return None;
    }
    Some(if negative { -n } else { n })
}

/// A scaled value's text with its scale's digits (1234 at 2 is 12.34).
pub fn scaled_text(n: i128, scale: u8) -> String {
    let digits = n.unsigned_abs().to_string();
    let scale = usize::from(scale);
    let sign = if n < 0 { "-" } else { "" };
    if scale == 0 {
        return format!("{sign}{digits}");
    }
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    format!("{sign}{whole}.{fraction}")
}

#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    pub name: String,
    pub data: Data,
}

/// Python's `int()` of text, for the digits it shares with ASCII: whitespace around, a sign,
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
            Some(PyValue::Float(f)) => (f.fract() == 0.0 && *f >= -TWO_63 && *f < TWO_63)
                .then_some(Some(mage_num::f64_to_i64(*f))),
            Some(PyValue::Bool(b)) => Some(Some(i64::from(*b))),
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

/// pyarrow's type of an object column (NaN floats are nulls, as `from_pandas` reads them).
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

/// pandas' type for a column of Python values (`lib.maybe_convert_objects`).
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

/// An exact column's data: decimals with its scale, or the numbers' text.
fn exact_column(name: &str, values: &[Option<PyValue>], exact: Exact) -> Result<Data, SingerError> {
    match exact {
        Exact::Decimal(scale) => values
            .iter()
            .map(|v| match v {
                None => Ok(None),
                Some(PyValue::Float(f)) if f.is_nan() => Ok(None),
                Some(PyValue::Bool(b)) => Ok(Some(i128::from(*b) * 10i128.pow(u32::from(scale)))),
                Some(value) => scaled_value(&exact_text(value), scale)
                    .map(Some)
                    .ok_or_else(|| {
                        invalid(format!(
                            "Column {name}: {} is no number a decimal(38, {scale}) holds.",
                            exact_text(value)
                        ))
                    }),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(|scaled| Data::Decimal(scaled, scale)),
        Exact::Text => Ok(Data::Text(
            values
                .iter()
                .map(|v| match v {
                    None => None,
                    Some(PyValue::Float(f)) if f.is_nan() => None,
                    Some(value) => Some(exact_text(value)),
                })
                .collect(),
        )),
        Exact::Float => unreachable!("a float column is not exact"),
    }
}

/// `frame_from_records`' column for `name`. Numbers a float cannot hold came as their text
/// (the writer reads records exactly for its exact columns); elsewhere they are the floats
/// pandas made of them, as before.
fn column(name: &str, mut values: Vec<Option<PyValue>>, properties: Option<&PyValue>) -> Data {
    for value in values.iter_mut().flatten() {
        if let PyValue::Decimal(text) = value {
            *value = PyValue::Float(text.parse().unwrap_or(f64::NAN));
        }
    }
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
                let position = if let Some(position) = self.index.get(&name) {
                    *position
                } else {
                    self.cells.push(vec![None; self.rows]);
                    self.names.push(name.clone());
                    self.index.insert(name, self.names.len() - 1);
                    self.names.len() - 1
                };
                self.cells[position][self.row] = (!value.is_null()).then_some(value);
            }
        }
        self.row += 1;
    }

    /// `frame_from_records`' columns.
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

    /// The columns, the exact ones as `exact` says; the others as `finish` makes them.
    pub fn finish_exact(
        self,
        properties: Option<&PyValue>,
        exact: &ExactColumns,
    ) -> Result<Vec<Column>, SingerError> {
        self.names
            .into_iter()
            .zip(self.cells)
            .map(|(name, values)| {
                let data = match exact.get(&name) {
                    Some(form @ (Exact::Decimal(_) | Exact::Text)) => {
                        exact_column(&name, &values, *form)?
                    }
                    _ => column(&name, values, properties),
                };
                Ok(Column { name, data })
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
        Data::Decimal(values, scale) => match values.iter().flatten().next() {
            Some(n) => return Err(not_text(name, &scaled_text(*n, *scale))),
            None => vec![None; values.len()],
        },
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

/// Text for a value pyarrow cannot type: JSON for dicts and lists, `str()` for the rest.
pub fn as_text(value: &PyValue) -> String {
    match value {
        PyValue::List(_) | PyValue::Dict(_) => value.dumps(),
        scalar => scalar.py_str_any(),
    }
}

impl Column {
    /// `pandas_type`, `numpy_type` and metadata in pyarrow's pandas metadata.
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
            Data::Decimal(_, scale) => {
                return (
                    "decimal".into(),
                    "object".into(),
                    serde_json::json!({"precision": 38, "scale": scale}),
                );
            }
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
                    out.push_str(&crate::pyvalue::float_str(values[row]));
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
            Data::Decimal(values, scale) => {
                if let Some(n) = values[row] {
                    out.push_str(&scaled_text(n, *scale));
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
    let rest = u32::try_from(seconds.rem_euclid(86_400).max(0)).unwrap_or(u32::MAX);
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = (if z >= 0 { z } else { z - 146_096 }) / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = u32::try_from((doy - (153 * mp + 2) / 5 + 1).max(0)).unwrap_or(u32::MAX);
    let month = u32::try_from((if mp < 10 { mp + 3 } else { mp - 9 }).max(0)).unwrap_or(u32::MAX);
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
    let (y, mo, d, h, mi, s) = civil(seconds);
    let _ = write!(out, "{}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}", year_text(y));
}

/// `str()` of a pandas Timestamp in UTC: microseconds when there are any, nanoseconds when
/// there are those.
fn timestamp_text(p: &Parsed, out: &mut String) {
    date_time_text(p.seconds, out);
    if !p.nanos.is_multiple_of(1_000) {
        let _ = write!(out, ".{:09}", p.nanos);
    } else if p.nanos != 0 {
        let _ = write!(out, ".{:06}", p.nanos / 1_000);
    }
    out.push_str("+00:00");
}

fn naive_text(p: &Parsed, format: &NaiveFormat, out: &mut String) {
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

/// A CSV field as Python's csv module writes it (`QUOTE_MINIMAL`).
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

/// pyarrow's pandas metadata for the frame (a `RangeIndex` of `rows`).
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

/// A double as pandas' JSON writer (ujson's `modp_dtoa2`, 10 decimals) writes it; None for
/// NaN and infinities, which it writes as null.
pub fn json_double(value: f64) -> Option<String> {
    const SCALE: u64 = 10_000_000_000;

    if !value.is_finite() {
        return None;
    }
    let negative = value < 0.0;
    let magnitude = value.abs();
    if magnitude > 1e16 || (magnitude != 0.0 && magnitude < 1e-15) {
        return Some(general(value));
    }
    let mut whole = mage_num::f64_to_u64(magnitude);
    let scaled = (magnitude - whole as f64) * SCALE as f64;
    let mut frac = mage_num::f64_to_u64(scaled);
    let diff = scaled - frac as f64;
    #[allow(
        clippy::float_cmp,
        reason = "exactly half rounds to even, as Python rounds"
    )]
    if diff > 0.5 || (diff == 0.5 && (frac == 0 || frac & 1 == 1)) {
        frac += 1;
        if frac >= SCALE {
            frac = 0;
            whole += 1;
        }
    }
    let mut out = String::new();
    if negative {
        out.push('-');
    }
    out.push_str(&whole.to_string());
    out.push('.');
    if frac == 0 {
        out.push('0');
    } else {
        out.push_str(format!("{frac:010}").trim_end_matches('0'));
    }
    Some(out)
}

/// C's `%.10g` for the values written in exponent form.
fn general(value: f64) -> String {
    let text = format!("{value:.9e}");
    let (mantissa, exponent) = text.split_once('e').expect("an exponent");
    let mantissa = mantissa.trim_end_matches('0').trim_end_matches('.');
    let exponent: i32 = exponent.parse().expect("an exponent");
    let sign = if exponent < 0 { '-' } else { '+' };
    format!("{mantissa}e{sign}{:02}", exponent.abs())
}

/// A string as pandas' JSON writer escapes it: ASCII only, `/` escaped.
fn json_string(text: &str, out: &mut String) {
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '/' => out.push_str("\\/"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 || (c as u32) > 0x7e => {
                let mut units = [0u16; 2];
                for unit in c.encode_utf16(&mut units) {
                    let _ = write!(out, "\\u{unit:04x}");
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// A Python value as pandas' JSON writer writes an object cell.
fn json_value(value: &PyValue, out: &mut String) {
    match value {
        PyValue::Null => out.push_str("null"),
        PyValue::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        PyValue::Int(digits) | PyValue::Decimal(digits) => out.push_str(digits),
        PyValue::Float(f) => out.push_str(json_double(*f).as_deref().unwrap_or("null")),
        PyValue::Str(s) => json_string(s, out),
        PyValue::List(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                json_value(item, out);
            }
            out.push(']');
        }
        PyValue::Dict(fields) => {
            out.push('{');
            for (i, (key, item)) in fields.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                json_string(key, out);
                out.push(':');
                json_value(item, out);
            }
            out.push('}');
        }
    }
}

impl Column {
    fn json_cell(&self, row: usize, out: &mut String) {
        let null = |out: &mut String| out.push_str("null");
        match &self.data {
            Data::NullableInt(values) => match values[row] {
                Some(n) => out.push_str(&n.to_string()),
                None => null(out),
            },
            Data::Int(values) => out.push_str(&values[row].to_string()),
            Data::UInt(values) => out.push_str(&values[row].to_string()),
            Data::Float(values) => {
                out.push_str(json_double(values[row]).as_deref().unwrap_or("null"));
            }
            Data::Bool(values) => out.push_str(if values[row] { "true" } else { "false" }),
            Data::Text(values) => match &values[row] {
                Some(s) => json_string(s, out),
                None => null(out),
            },
            Data::Objects(values, _) => match &values[row] {
                Some(v) => json_value(v, out),
                None => null(out),
            },
            // pandas writes a Decimal as a JSON number with its digits.
            Data::Decimal(values, scale) => match values[row] {
                Some(n) => out.push_str(&scaled_text(n, *scale)),
                None => null(out),
            },
            // Not in a sample: frame_from_records leaves date-time text as text.
            Data::Dates(values, _, _) => match &values[row] {
                Some(p) => {
                    let mut text = String::new();
                    timestamp_text(p, &mut text);
                    json_string(&text, out);
                }
                None => null(out),
            },
        }
    }
}

/// `df.to_json(date_format='iso', date_unit='us')`: each column's values by row label.
pub fn to_json(columns: &[Column], rows: usize) -> String {
    let mut out = String::from("{");
    for (i, column) in columns.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        json_string(&column.name, &mut out);
        out.push_str(":{");
        for row in 0..rows {
            if row > 0 {
                out.push(',');
            }
            let _ = write!(out, "\"{row}\":");
            column.json_cell(row, &mut out);
        }
        out.push('}');
    }
    out.push('}');
    out
}
