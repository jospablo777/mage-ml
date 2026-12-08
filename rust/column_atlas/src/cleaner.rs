//! Kernels of the editor's output analysis (`mage_ai/data_cleaner`), each the Rust version of
//! one Python function, with the same result: the JSON MageML stores is the same text. The
//! numbers are numpy's: sums by numpy's pairwise summation, an integer column summed as
//! float64 in numpy's 8,192-value buffers, medians as numpy takes them, value counts by
//! count with ties in order of first appearance (pandas).

use polars::prelude::*;
use rayon::prelude::*;
use serde::Serialize;
use serde_json::Value;

use crate::error::AtlasError;

/// numpy's pairwise summation of float64 values (`pairwise_sum_DOUBLE`).
fn pairwise(values: &[f64]) -> f64 {
    let n = values.len();
    if n < 8 {
        let mut sum = -0.0;
        for value in values {
            sum += value;
        }
        sum
    } else if n <= 128 {
        let mut r = [0.0f64; 8];
        r.copy_from_slice(&values[..8]);
        let whole = n - n % 8;
        let mut i = 8;
        while i < whole {
            for (j, slot) in r.iter_mut().enumerate() {
                *slot += values[i + j];
            }
            i += 8;
        }
        let mut sum = ((r[0] + r[1]) + (r[2] + r[3])) + ((r[4] + r[5]) + (r[6] + r[7]));
        for value in &values[whole..] {
            sum += value;
        }
        sum
    } else {
        let mut half = n / 2;
        half -= half % 8;
        pairwise(&values[..half]) + pairwise(&values[half..])
    }
}

/// numpy's `sum` of float64 values: the identity plus the pairwise sum.
pub fn numpy_sum(values: &[f64]) -> f64 {
    0.0 + pairwise(values)
}

/// A count kept as i64 (for numpy's sums), back as usize; None when absent or negative.
fn count_of(value: Option<&i64>) -> Option<usize> {
    usize::try_from(*value?).ok()
}

/// numpy's `sum(dtype=float64)` of integers: cast in buffers of 8,192 values, each summed
/// pairwise into the running total.
pub fn numpy_sum_ints(values: &[i64]) -> f64 {
    let mut total = 0.0;
    let mut buffer = Vec::with_capacity(8192.min(values.len()));
    for chunk in values.chunks(8192) {
        buffer.clear();
        buffer.extend(chunk.iter().map(|&v| v as f64));
        total += pairwise(&buffer);
    }
    total
}

/// numpy's median of values with no NaN: the mean (numpy's, from 0.0) of the middle value
/// or of the two middle values.
pub(crate) fn median(mut values: Vec<f64>) -> f64 {
    let n = values.len();
    if n == 0 {
        return f64::NAN;
    }
    let middle = n / 2;
    let (_, &mut upper, _) = values.select_nth_unstable_by(middle, f64::total_cmp);
    if n % 2 == 1 {
        0.0 + upper
    } else {
        let lower = values[..middle]
            .iter()
            .copied()
            .max_by(f64::total_cmp)
            .unwrap_or(upper);
        (0.0 + (lower + upper)) / 2.0
    }
}

/// The largest and smallest of values with no NaN (callers refuse -0.0, whose order numpy
/// leaves to the platform).
pub(crate) fn max_min(values: &[f64]) -> (f64, f64) {
    let max = values
        .iter()
        .copied()
        .max_by(f64::total_cmp)
        .unwrap_or(f64::NAN);
    let min = values
        .iter()
        .copied()
        .min_by(f64::total_cmp)
        .unwrap_or(f64::NAN);
    (max, min)
}

/// Python's `round(value, digits)` for a float: the nearest float to the value rounded at
/// `digits` decimals, half to even on the exact binary value.
pub fn python_round(value: f64, digits: usize) -> f64 {
    if !value.is_finite() {
        return value;
    }
    // Rust prints the exact binary value rounded half to even at the precision asked.
    format!("{value:.digits$}").parse().unwrap_or(value)
}

/// A column of the analysis: floats carry NaN for null, text borrows the frame's.
enum Data<'a> {
    Int(Vec<i64>),
    Float(Vec<f64>),
    Bool(Vec<Option<bool>>),
    Text(Vec<Option<&'a str>>),
}

impl<'a> Data<'a> {
    fn from_series(series: &'a Series) -> Result<Self, AtlasError> {
        let unsupported = || {
            AtlasError::Invalid(format!(
                "the analysis kernel does not take a {} column",
                series.dtype()
            ))
        };
        Ok(match series.dtype() {
            DataType::Int64 => {
                if series.null_count() > 0 {
                    return Err(unsupported());
                }
                Data::Int(series.i64().map_err(engine)?.into_no_null_iter().collect())
            }
            DataType::Float64 => Data::Float(
                series
                    .f64()
                    .map_err(engine)?
                    .iter()
                    .map(|v| v.unwrap_or(f64::NAN))
                    .collect(),
            ),
            DataType::Boolean => Data::Bool(series.bool().map_err(engine)?.iter().collect()),
            DataType::String => Data::Text(series.str().map_err(engine)?.iter().collect()),
            _ => return Err(unsupported()),
        })
    }

    fn len(&self) -> usize {
        match self {
            Data::Int(v) => v.len(),
            Data::Float(v) => v.len(),
            Data::Bool(v) => v.len(),
            Data::Text(v) => v.len(),
        }
    }

    /// The value of a row as pandas shows it, None for null.
    fn key(&self, row: usize) -> Option<Key<'a>> {
        match self {
            Data::Int(v) => Some(Key::Int(v[row])),
            Data::Float(v) => (!v[row].is_nan()).then(|| Key::Float(v[row].to_bits())),
            Data::Bool(v) => v[row].map(Key::Bool),
            Data::Text(v) => v[row].map(Key::Text),
        }
    }
}

const NULL_CODE: u32 = u32::MAX;

/// Each row's value as a code, one per distinct value as pandas counts them (-0.0 and 0.0
/// one value), `NULL_CODE` for null; and the number of codes.
fn encode(data: &Data) -> (Vec<u32>, usize) {
    let mut index: PlHashMap<Key, u32> = PlHashMap::default();
    let codes = (0..data.len())
        .map(|row| match data.key(row) {
            None => NULL_CODE,
            Some(key) => {
                let hashed = match key {
                    Key::Float(bits) if f64::from_bits(bits) == 0.0 => Key::Float(0),
                    other => other,
                };
                let next = u32::try_from(index.len())
                    .expect("Polars' u32 row index keeps a column under 2^32 values");
                *index.entry(hashed).or_insert(next)
            }
        })
        .collect();
    (codes, index.len())
}

/// Counts the codes of a set of rows: reusable buffers.
struct Counter {
    counts: Vec<u64>,
    /// (code, first row) in order of first appearance.
    seen: Vec<(u32, usize)>,
}

impl Counter {
    fn new(distinct: usize) -> Self {
        Counter {
            counts: vec![0; distinct],
            seen: Vec::new(),
        }
    }

    /// Value counts of the rows: (first row of the value, count), by count, ties in order
    /// of first appearance (pandas), and the number of non-null rows.
    fn count(&mut self, codes: &[u32], rows: &[usize]) -> (Vec<(usize, u64)>, u64) {
        for &(code, _) in &self.seen {
            self.counts[code as usize] = 0;
        }
        self.seen.clear();
        let mut non_null = 0;
        for &row in rows {
            let code = codes[row];
            if code == NULL_CODE {
                continue;
            }
            non_null += 1;
            let slot = &mut self.counts[code as usize];
            if *slot == 0 {
                self.seen.push((code, row));
            }
            *slot += 1;
        }
        let mut counted: Vec<(usize, u64)> = self
            .seen
            .iter()
            .map(|&(code, row)| (row, self.counts[code as usize]))
            .collect();
        counted.sort_by_key(|(_, count)| std::cmp::Reverse(*count));
        (counted, non_null)
    }
}

pub(crate) fn engine(error: impl std::fmt::Display) -> AtlasError {
    AtlasError::Engine(error.to_string())
}

/// A value as a JSON number or text, typed as pandas gives it.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Key<'a> {
    Int(i64),
    /// Float bits.
    Float(u64),
    Bool(bool),
    Text(&'a str),
}

impl Key<'_> {
    fn json(&self) -> Value {
        match self {
            Key::Int(v) => Value::from(*v),
            Key::Float(bits) => float_json(f64::from_bits(*bits)),
            Key::Bool(v) => Value::from(*v),
            Key::Text(v) => Value::from(*v),
        }
    }
}

/// A float as JSON; NaN and infinities null, as simplejson writes them with `ignore_nan`.
pub(crate) fn float_json(value: f64) -> Value {
    serde_json::Number::from_f64(value).map_or(Value::Null, Value::Number)
}

/// What `build_buckets` returns: the bucket edges, `max_buckets + 1` of them.
fn bucket_edges(min_value: f64, max_value: f64, max_buckets: usize) -> Vec<f64> {
    let total_interval = 1.0 + (max_value - min_value);
    let mut interval = total_interval / max_buckets as f64;
    if interval > 1.0 {
        interval = interval.ceil();
    } else {
        interval = python_round(interval * 100.0, 1) / 100.0;
    }
    // Python: min_value + (i * interval), the product an int when interval was ceiled.
    (0..=max_buckets)
        .map(|i| min_value + (i as f64 * interval))
        .collect()
}

#[derive(Serialize)]
struct Range {
    max: Value,
    min: Value,
}

#[derive(Serialize)]
struct Point {
    count: usize,
    count_distinct: usize,
    null_value_rate: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    average: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    median: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    min: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sum: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mode: Option<Value>,
    /// [[value, count], ...]; Python makes the dict, whose keys simplejson writes.
    #[serde(skip_serializing_if = "Option::is_none")]
    value_counts: Option<Vec<(Value, u64)>>,
}

#[derive(Serialize)]
struct XMetadata<'a> {
    label: &'a str,
    label_type: &'static str,
}

#[derive(Serialize)]
struct Chart<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    x: &'a [Range],
    x_metadata: XMetadata<'a>,
    y: Vec<Point>,
}

/// The feature kinds of `build_time_series_data`.
#[derive(Clone, Copy, PartialEq)]
enum Summary {
    Number,
    Category,
}

fn numeric_point(data: &Data, rows: &[usize], point: &mut Point) {
    match data {
        Data::Int(v) => {
            let values: Vec<i64> = rows.iter().map(|&r| v[r]).collect();
            if values.is_empty() {
                point.average = Some(Value::from(0));
                point.max = Some(Value::Null);
                point.median = Some(Value::Null);
                point.min = Some(Value::Null);
                point.sum = Some(Value::from(0));
                return;
            }
            let total = numpy_sum_ints(&values);
            point.average = Some(float_json(total / values.len() as f64));
            let (Some(&low), Some(&high)) = (values.iter().min(), values.iter().max()) else {
                return;
            };
            point.max = Some(Value::from(high));
            point.median = Some(float_json(median(
                values.iter().map(|&v| v as f64).collect(),
            )));
            point.min = Some(Value::from(low));
            point.sum = Some(Value::from(
                values.iter().fold(0i64, |sum, v| sum.wrapping_add(*v)),
            ));
        }
        Data::Float(v) => {
            let values: Vec<f64> = rows.iter().map(|&r| v[r]).filter(|x| !x.is_nan()).collect();
            if values.is_empty() {
                point.average = Some(Value::from(0));
                point.max = Some(Value::Null);
                point.median = Some(Value::Null);
                point.min = Some(Value::Null);
                point.sum = Some(float_json(0.0));
                return;
            }
            let total = numpy_sum(&values);
            point.average = Some(float_json(total / values.len() as f64));
            let (max, min) = max_min(&values);
            point.max = Some(float_json(max));
            point.min = Some(float_json(min));
            point.median = Some(float_json(median(values.clone())));
            point.sum = Some(float_json(total));
        }
        Data::Bool(_) | Data::Text(_) => {}
    }
}

/// The summary of one bucket's rows: counts and the null rate, then the numbers' statistics
/// or the categories' mode and top 12 counts.
fn bucket_point(
    data: &Data,
    rows: &[usize],
    counts: &[(usize, u64)],
    non_null: u64,
    summary: Summary,
) -> Point {
    let series_count = rows.len() as u64;
    let mut point = Point {
        count: usize::try_from(non_null).unwrap_or(usize::MAX),
        count_distinct: counts.len(),
        null_value_rate: if series_count == 0 {
            Value::from(0)
        } else {
            float_json((series_count - non_null) as f64 / series_count as f64)
        },
        average: None,
        max: None,
        median: None,
        min: None,
        sum: None,
        mode: None,
        value_counts: None,
    };
    match summary {
        Summary::Number => numeric_point(data, rows, &mut point),
        Summary::Category => {
            let shown = |row: usize| data.key(row).map(|k| k.json());
            if let Some(&(row, _)) = counts.first() {
                point.mode = shown(row);
                point.value_counts = Some(
                    counts
                        .iter()
                        .take(12)
                        .map(|&(row, count)| (shown(row).unwrap_or(Value::Null), count))
                        .collect(),
                );
            }
        }
    }
    point
}

/// The rows of each bucket between consecutive `edges` (epoch seconds), as pandas cuts
/// them: a value on an edge goes to the bucket it starts.
fn rows_by_bucket(raw: &[Option<i64>], per_second: f64, edges: &[f64]) -> Vec<Vec<usize>> {
    let buckets = edges.len() - 1;
    let mut rows_by_bucket: Vec<Vec<usize>> = vec![Vec::new(); buckets];
    for (row, value) in raw.iter().enumerate() {
        let Some(value) = value else { continue };
        let epoch = *value as f64 / per_second;
        let found = edges.partition_point(|edge| *edge <= epoch);
        if found == 0 || found > buckets {
            continue;
        }
        let bucket = found - 1;
        if epoch < edges[bucket + 1] {
            rows_by_bucket[bucket].push(row);
        }
    }
    rows_by_bucket
}

/// The features to chart, each with its summary, checked: as long as the datetime column,
/// numeric when summed, and without -0.0 (numpy's min and max of it differ by platform).
fn checked_features<'a>(
    frame: &'a DataFrame,
    features: &'a [(String, String)],
    rows: usize,
) -> Result<Vec<(&'a str, &'a Series, Summary)>, AtlasError> {
    let mut columns = Vec::with_capacity(features.len());
    for (name, kind) in features {
        let series = frame.column(name).map_err(engine)?.as_materialized_series();
        if series.len() != rows {
            return Err(AtlasError::Invalid("columns of different lengths".into()));
        }
        let summary = match kind.as_str() {
            "number" => Summary::Number,
            "category" => Summary::Category,
            other => return Err(AtlasError::Invalid(format!("unknown summary {other}"))),
        };
        if summary == Summary::Number
            && !matches!(series.dtype(), DataType::Int64 | DataType::Float64)
        {
            return Err(AtlasError::Invalid(format!("{name} is not numeric")));
        }
        // numpy's minimum and maximum between -0.0 and 0.0 differ by platform: Python.
        if summary == Summary::Number
            && series.dtype() == &DataType::Float64
            && series
                .f64()
                .map_err(engine)?
                .iter()
                .flatten()
                .any(|v| v == 0.0 && v.is_sign_negative())
        {
            return Err(AtlasError::Invalid(format!("{name} holds -0.0")));
        }
        columns.push((name.as_str(), series, summary));
    }
    Ok(columns)
}

/// `charts.build_time_series_data(df, features, datetime_column)` on a frame of the
/// datetime column and the features (`kinds`: "number" or "category", in the features'
/// order). None when the column has at most one value.
pub fn time_series(
    frame: &DataFrame,
    datetime_column: &str,
    features: &[(String, String)],
) -> Result<Option<String>, AtlasError> {
    let column = frame.column(datetime_column).map_err(engine)?;
    let DataType::Datetime(unit, _) = column.dtype() else {
        return Err(AtlasError::Invalid(format!(
            "{datetime_column} is not a datetime column"
        )));
    };
    let per_second = match unit {
        TimeUnit::Nanoseconds => 1e9,
        TimeUnit::Microseconds => 1e6,
        TimeUnit::Milliseconds => 1e3,
    };
    let raw: Vec<Option<i64>> = column
        .as_materialized_series()
        .to_physical_repr()
        .i64()
        .map_err(engine)?
        .iter()
        .collect();
    let present: Vec<i64> = raw.iter().flatten().copied().collect();
    let (Some(&first), Some(&last)) = (present.iter().min(), present.iter().max()) else {
        return Ok(None);
    };
    if present.len() <= 1 {
        return Ok(None);
    }
    // Timestamp.timestamp(): round(value / units per second, 6).
    let timestamp = |value: i64| python_round(value as f64 / per_second, 6);
    let low = timestamp(first);
    let high = timestamp(last);
    let edges = bucket_edges(low, high, 40);
    let buckets = edges.len() - 1;

    let rows_by_bucket = rows_by_bucket(&raw, per_second, &edges);

    let x: Vec<Range> = (0..buckets)
        .map(|i| Range {
            max: float_json(edges[i + 1]),
            min: float_json(edges[i]),
        })
        .collect();

    let columns = checked_features(frame, features, raw.len())?;

    // One chart per feature, the features in parallel.
    let charts = columns
        .par_iter()
        .map(|&(name, series, summary)| {
            let data = Data::from_series(series)?;
            let (codes, distinct) = encode(&data);
            let mut counter = Counter::new(distinct);
            let y = rows_by_bucket
                .iter()
                .map(|rows| {
                    let (counts, non_null) = counter.count(&codes, rows);
                    bucket_point(&data, rows, &counts, non_null, summary)
                })
                .collect();
            Ok((
                name,
                Chart {
                    kind: "line_chart",
                    x: &x,
                    x_metadata: XMetadata {
                        label: datetime_column,
                        label_type: "range",
                    },
                    y,
                },
            ))
        })
        .collect::<Result<Vec<(&str, Chart)>, AtlasError>>()?;
    // A list, in the features' order (a serde_json map sorts its keys).
    serde_json::to_string(&charts).map(Some).map_err(engine)
}

/// Python's `str.isspace` (what `re`'s `\\s` matches in a str pattern).
pub(crate) fn python_space(c: char) -> bool {
    matches!(
        c,
        '\t'..='\r'
            | '\x1c'..='\x1f'
            | ' '
            | '\u{85}'
            | '\u{a0}'
            | '\u{1680}'
            | '\u{2000}'..='\u{200a}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{202f}'
            | '\u{205f}'
            | '\u{3000}'
    )
}

/// The characters Python (3.12, Unicode 15) and pyarrow (pandas' str columns) lowercase
/// differently: 'İ' (two characters in Python), 'Σ' (by context in Python), and letters
/// newer than Unicode 15. Their whitespace is the same (`python_space`).
fn engines_differ(c: char) -> bool {
    matches!(
        c,
        '\u{130}'
            | '\u{3a3}'
            | '\u{1c89}'
            | '\u{a7cb}'
            | '\u{a7cc}'
            | '\u{a7ce}'
            | '\u{a7d2}'
            | '\u{a7d4}'
            | '\u{a7da}'
            | '\u{a7dc}'
            | '\u{10d50}'..='\u{10d65}'
            | '\u{16ea0}'..='\u{16eb8}'
    )
}

/// The punctuation `StatisticsCalculator` replaces with a space before counting words.
fn punctuation(c: char) -> bool {
    matches!(
        c,
        ':' | ';'
            | '.'
            | ','
            | '/'
            | '\\'
            | '&'
            | '`'
            | '"'
            | '\''
            | '('
            | ')'
            | '['
            | ']'
            | '{'
            | '}'
    )
}

#[derive(Serialize)]
pub(crate) struct TextStatistics {
    avg_string_length: Value,
    min_character_count: usize,
    max_character_count: usize,
    max_word_count: usize,
    avg_word_count: Value,
    min_word_count: usize,
    /// [[word, count], ...], the 20 most frequent.
    word_distribution: Vec<(String, u64)>,
}

/// The TEXT statistics of `StatisticsCalculator` for a column of text with no nulls:
/// lengths in characters; words after punctuation becomes spaces, lowercasing, stripping
/// and splitting on whitespace runs; the 20 most frequent words. None when a value has a
/// character on which pandas' engines disagree (the caller runs Python).
pub fn text_statistics(values: &[&str]) -> Result<Option<String>, AtlasError> {
    if values.is_empty() {
        return Err(AtlasError::Invalid("no values".into()));
    }
    match text_statistics_of(values) {
        None => Ok(None),
        Some(statistics) => serde_json::to_string(&statistics).map(Some).map_err(engine),
    }
}

impl TextStatistics {
    /// The statistics as (name, value) in the order Python sets them.
    pub(crate) fn pairs(self) -> Vec<(&'static str, Value)> {
        vec![
            ("avg_string_length", self.avg_string_length),
            ("min_character_count", Value::from(self.min_character_count)),
            ("max_character_count", Value::from(self.max_character_count)),
            ("max_word_count", Value::from(self.max_word_count)),
            ("avg_word_count", self.avg_word_count),
            ("min_word_count", Value::from(self.min_word_count)),
            (
                "word_distribution",
                Value::from(
                    self.word_distribution
                        .into_iter()
                        .map(|(word, count)| serde_json::json!([word, count]))
                        .collect::<Vec<_>>(),
                ),
            ),
        ]
    }
}

/// `text_statistics` for at least one value, None when Python has to compute them.
pub(crate) fn text_statistics_of(values: &[&str]) -> Option<TextStatistics> {
    let mut lengths = Vec::with_capacity(values.len());
    let mut word_counts = Vec::with_capacity(values.len());
    let mut words: PlHashMap<String, usize> = PlHashMap::default();
    let mut distribution: Vec<(String, u64)> = Vec::new();
    let mut text = String::new();
    for value in values {
        if value.chars().any(engines_differ) {
            return None;
        }
        lengths.push(i64::try_from(value.chars().count()).ok()?);
        text.clear();
        for c in value.chars() {
            if punctuation(c) {
                text.push(' ');
            } else {
                text.extend(c.to_lowercase());
            }
        }
        let trimmed = text.trim_matches(python_space);
        // re.split(r'\s+', ...): an empty text is one empty word.
        let mut count = 0i64;
        let mut add = |word: &str| {
            count += 1;
            if let Some(&position) = words.get(word) {
                distribution[position].1 += 1;
            } else {
                words.insert(word.to_string(), distribution.len());
                distribution.push((word.to_string(), 1));
            }
        };
        if trimmed.is_empty() {
            add("");
        } else {
            for word in trimmed.split(python_space).filter(|w| !w.is_empty()) {
                add(word);
            }
        }
        word_counts.push(count);
    }
    distribution.sort_by_key(|(_, count)| std::cmp::Reverse(*count));
    distribution.truncate(20);
    let mean = |v: &[i64]| float_json(numpy_sum_ints(v) / v.len() as f64);
    Some(TextStatistics {
        avg_string_length: mean(&lengths),
        min_character_count: count_of(lengths.iter().min())?,
        max_character_count: count_of(lengths.iter().max())?,
        max_word_count: count_of(word_counts.iter().max())?,
        avg_word_count: mean(&word_counts),
        min_word_count: count_of(word_counts.iter().min())?,
        word_distribution: distribution,
    })
}

/// A pattern of `column_type_detector` as pandas matches it on a str column
/// (`Series.str.match`, pyarrow's RE2): the leading `^` dropped and the pattern wrapped in
/// `^(...)`; `\d` ASCII digits; `\s` RE2's `[\t\n\f\r ]`; `$` the end of the text.
pub fn re2_match_pattern(python: &str) -> Result<regex::Regex, AtlasError> {
    translate_pattern(python, false)
}

/// A pattern as Python's `re.match` reads it (pandas on an object column): anchored at the
/// start; `\d` Unicode digits; `\s` Python's whitespace (`str.isspace`); `$` the end of
/// the text or before a newline that ends it.
pub fn python_match_pattern(python: &str) -> Result<regex::Regex, AtlasError> {
    translate_pattern(python, true)
}

const PYTHON_SPACE_CLASS: &str =
    r"\t-\r\x1c-\x1f \x{85}\x{a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}";

fn translate_pattern(python: &str, python_flavor: bool) -> Result<regex::Regex, AtlasError> {
    const META: &str = r"\.+*?()|[]{}^$#&-~";
    let body = python.strip_prefix('^').unwrap_or(python);
    let mut out = String::from("^(?:");
    let mut chars = body.chars().peekable();
    let mut in_class = false;
    let mut class_start = false;
    while let Some(c) = chars.next() {
        let at_class_start = class_start;
        class_start = false;
        match c {
            '\\' => {
                let escaped = chars
                    .next()
                    .ok_or_else(|| AtlasError::Invalid("pattern ends with \\".into()))?;
                match (escaped, in_class) {
                    ('d', _) if python_flavor => out.push_str(r"\d"),
                    ('s', false) if python_flavor => {
                        out.push('[');
                        out.push_str(PYTHON_SPACE_CLASS);
                        out.push(']');
                    }
                    ('s', true) if python_flavor => out.push_str(PYTHON_SPACE_CLASS),
                    ('d', false) => out.push_str("[0-9]"),
                    ('d', true) => out.push_str("0-9"),
                    ('s', false) => out.push_str(r"[\t\n\f\r ]"),
                    ('s', true) => out.push_str(r"\t\n\f\r "),
                    ('n' | 'r' | 't' | 'f', _) => {
                        out.push('\\');
                        out.push(escaped);
                    }
                    (e, _) if e.is_ascii_punctuation() => {
                        if META.contains(e) {
                            out.push('\\');
                        }
                        out.push(e);
                    }
                    (e, _) => return Err(AtlasError::Invalid(format!("unsupported escape \\{e}"))),
                }
            }
            '[' if !in_class => {
                in_class = true;
                class_start = true;
                out.push('[');
                if let Some(caret) = chars.next_if_eq(&'^') {
                    out.push(caret);
                }
            }
            ']' if in_class && !at_class_start => {
                in_class = false;
                out.push(']');
            }
            c if in_class && META.contains(c) && c != '-' => {
                out.push('\\');
                out.push(c);
            }
            '$' if python_flavor => out.push_str(r"(?:\n?\z)"),
            c => out.push(c),
        }
    }
    out.push(')');
    regex::Regex::new(&out).map_err(|e| AtlasError::Invalid(format!("{python}: {e}")))
}

/// The patterns of `column_type_detector`, compiled once per pattern text and flavor.
pub(crate) fn cached_flavored_pattern(
    python: &str,
    python_flavor: bool,
) -> Result<std::sync::Arc<regex::Regex>, AtlasError> {
    let key = format!("{}{python}", if python_flavor { "py:" } else { "re2:" });
    cached_by_key(&key, || translate_pattern(python, python_flavor))
}

fn cached_pattern(python: &str) -> Result<std::sync::Arc<regex::Regex>, AtlasError> {
    cached_flavored_pattern(python, false)
}

fn cached_by_key(
    key: &str,
    compile: impl FnOnce() -> Result<regex::Regex, AtlasError>,
) -> Result<std::sync::Arc<regex::Regex>, AtlasError> {
    static CACHE: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<String, std::sync::Arc<regex::Regex>>>,
    > = std::sync::OnceLock::new();
    let cache = CACHE.get_or_init(Default::default);
    let mut cache = cache
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(regex) = cache.get(key) {
        return Ok(regex.clone());
    }
    let regex = std::sync::Arc::new(compile()?);
    cache.insert(key.to_string(), regex.clone());
    Ok(regex)
}

/// The patterns `infer_object_type` matches, by their names in `column_type_detector`.
#[derive(serde::Deserialize)]
pub struct TypePatterns {
    number: String,
    integer: String,
    datetime: String,
    email: String,
    phone_number: String,
    zip_code: String,
    list: String,
}

const PHONE_WORDS: [&str; 2] = ["phone", "landline"];
const ZIP_WORDS: [&str; 4] = ["zip", "postal", "zipcode", "postcode"];

/// `column_type_detector.infer_object_type` for a column of text (None for null): the
/// column type's value, or None when Python decides (text that all reads as integers, and
/// is neither phone numbers nor zip codes by its name: Python tries an int64 cast).
pub fn infer_text_type(
    values: &[Option<&str>],
    column_name: &str,
    category_threshold: usize,
    patterns: &TypePatterns,
) -> Result<Option<&'static str>, AtlasError> {
    let mut originals: PlHashMap<&str, ()> = PlHashMap::default();
    let mut has_null = false;
    let mut clean: Vec<&str> = Vec::with_capacity(values.len());
    for value in values {
        match value {
            None => has_null = true,
            Some(text) => {
                originals.insert(text, ());
                let stripped = text.trim_matches([' ', '\'', '"']);
                if !stripped.is_empty() {
                    clean.push(stripped);
                }
            }
        }
    }
    let series_nunique = originals.len() + usize::from(has_null);
    let clean_nunique = clean.iter().copied().collect::<PlHashSet<&str>>().len();
    if clean_nunique <= 2 {
        return Ok(Some("true_or_false"));
    }
    let length = clean.len() as f64;
    let name = column_name.to_lowercase();
    let named = |words: &[&str]| words.iter().any(|w| name.contains(w));
    let count = |pattern: &str| -> Result<f64, AtlasError> {
        let regex = cached_pattern(pattern)?;
        Ok(clean.iter().filter(|v| regex.is_match(v)).count() as f64)
    };
    let number = cached_pattern(&patterns.number)?;
    if clean.iter().all(|v| number.is_match(v)) {
        let integer = cached_pattern(&patterns.integer)?;
        if !clean.iter().all(|v| integer.is_match(v)) {
            return Ok(Some("number_with_decimals"));
        }
        if count(&patterns.phone_number)? / length >= 0.8 && named(&PHONE_WORDS) {
            return Ok(Some("phone_number"));
        }
        if count(&patterns.zip_code)? / length >= 0.8 && named(&ZIP_WORDS) {
            return Ok(Some("zip_code"));
        }
        return Ok(None);
    }
    if count(&patterns.datetime)? / length >= 0.5 {
        return Ok(Some("datetime"));
    }
    if count(&patterns.email)? / length >= 0.3 {
        return Ok(Some("email"));
    }
    if count(&patterns.phone_number)? / length >= 0.3 && named(&PHONE_WORDS) {
        return Ok(Some("phone_number"));
    }
    if count(&patterns.zip_code)? / length >= 0.3 && named(&ZIP_WORDS) {
        return Ok(Some("zip_code"));
    }
    if count(&patterns.list)? / length >= 0.3 {
        return Ok(Some("list"));
    }
    if series_nunique == 2 {
        return Ok(Some("true_or_false"));
    }
    if clean_nunique as f64 / length >= 0.8 {
        return Ok(Some("text"));
    }
    // len(str(x).split(" ")): the spaces plus one.
    let words = clean
        .iter()
        .map(|v| v.matches(' ').count() + 1)
        .max()
        .unwrap_or(0);
    if words > 40 {
        return Ok(Some("text"));
    }
    Ok(Some(if clean_nunique <= category_threshold {
        "category"
    } else {
        "category_high_cardinality"
    }))
}

/// `StandardizeCapitalizationSubRule.evaluate` for a column of text with no nulls and the
/// column's non-null count in the statistics: "uppercase" or "lowercase" when the rule
/// suggests that case, None when it suggests nothing. Its patterns are character classes
/// that match the same in Python's `re` and pyarrow's RE2: `[^A-Za-z]` counted per
/// character, `^[^a-z]*$` (no a-z), `^[^A-Z]*$` (no A-Z).
pub fn capitalization(values: &[&str], unfiltered_length: usize) -> Option<&'static str> {
    const NON_ALPHA_UB: f64 = 0.4;
    const ALPHA_RATIO_LB: f64 = 0.6;
    let mut new_length = 0usize;
    let mut uppercase = 0usize;
    let mut lowercase = 0usize;
    for value in values {
        let mut characters = 0usize;
        let mut non_alpha = 0usize;
        let mut has_lower = false;
        let mut has_upper = false;
        for c in value.chars() {
            characters += 1;
            if c.is_ascii_lowercase() {
                has_lower = true;
            } else if c.is_ascii_uppercase() {
                has_upper = true;
            } else {
                non_alpha += 1;
            }
        }
        // non_alpha / len: NaN for an empty text, which `<=` drops.
        let ratio = non_alpha as f64 / characters as f64;
        if ratio.is_nan() || ratio > NON_ALPHA_UB {
            continue;
        }
        new_length += 1;
        if !has_lower {
            uppercase += 1;
        } else if !has_upper {
            lowercase += 1;
        }
    }
    let kept = new_length as f64 / unfiltered_length as f64;
    if kept <= ALPHA_RATIO_LB {
        return None;
    }
    let mixedcase = new_length - uppercase - lowercase;
    let total = new_length as f64;
    let (upper, lower, mixed) = (
        uppercase as f64 / total,
        lowercase as f64 / total,
        mixedcase as f64 / total,
    );
    if upper == 1.0 || lower == 1.0 {
        return None;
    }
    // Python's max of the three, then `== uppercase_ratio` (a NaN max is never equal).
    let mut max = upper;
    for ratio in [lower, mixed] {
        if ratio > max {
            max = ratio;
        }
    }
    Some(if max == upper {
        "uppercase"
    } else {
        "lowercase"
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sums_follow_numpy() {
        assert_eq!(numpy_sum(&[]), 0.0);
        assert_eq!(numpy_sum(&[0.1, 0.2, 0.3]), 0.1 + 0.2 + 0.3);
        // numpy.sum(numpy.full(1000, 0.1)), pairwise: 100.00000000000001.
        assert_eq!(numpy_sum(&[0.1; 1000]), 100.000_000_000_000_01);
        assert_eq!(numpy_sum_ints(&[1, 2, 3]), 6.0);
    }

    #[test]
    fn rounding_is_pythons() {
        assert_eq!(python_round(2.5, 0), 2.0);
        assert_eq!(python_round(0.125, 2), 0.12);
        assert_eq!(median(vec![3.0, 1.0, 2.0, 4.0]), 2.5);
    }

    #[test]
    fn lowercase_is_pythons_where_the_engines_agree() {
        let table = include_str!("../tests/golden/python_lower.txt");
        let mut python: std::collections::HashMap<char, char> = std::collections::HashMap::new();
        for line in table.lines().filter(|l| !l.starts_with('#')) {
            let (from, to) = line.split_once(' ').unwrap();
            let code = |hex: &str| char::from_u32(u32::from_str_radix(hex, 16).unwrap()).unwrap();
            python.insert(code(from), code(to));
        }
        for c in (0..=0x0010_ffff_u32).filter_map(char::from_u32) {
            if engines_differ(c) {
                continue;
            }
            let lower: String = c.to_lowercase().collect();
            let expected = python.get(&c).copied().unwrap_or(c).to_string();
            assert_eq!(lower, expected, "U+{:04X}", c as u32);
        }
    }

    #[test]
    fn words_are_counted_as_python_counts_them() {
        let json = text_statistics(&["Hello, World!", "  a\u{a0}b\x1cc ", "...", "x"])
            .unwrap()
            .unwrap();
        let value: Value = serde_json::from_str(&json).unwrap();
        // "hello  world!" -> 2 words; "a b c" -> 3; "" -> 1 (re.split of ''); "x" -> 1.
        assert_eq!(value["max_word_count"], 3);
        assert_eq!(value["min_word_count"], 1);
        assert_eq!(
            value["word_distribution"][0],
            serde_json::json!(["hello", 1])
        );
        assert!(text_statistics(&["İ"]).unwrap().is_none());
    }

    #[test]
    fn patterns_match_as_pandas_matches_str_columns() {
        let golden: Value =
            serde_json::from_str(include_str!("../tests/golden/regex_matches.json")).unwrap();
        let strings: Vec<&str> = golden["strings"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s.as_str().unwrap())
            .collect();
        for (name, pattern) in golden["patterns"].as_object().unwrap() {
            for (flavor, regex) in [
                (
                    "matches",
                    re2_match_pattern(pattern.as_str().unwrap()).unwrap(),
                ),
                (
                    "python_matches",
                    python_match_pattern(pattern.as_str().unwrap()).unwrap(),
                ),
            ] {
                let expected = golden[flavor][name].as_array().unwrap();
                for (text, matched) in strings.iter().zip(expected) {
                    assert_eq!(
                        regex.is_match(text),
                        matched.as_bool().unwrap(),
                        "{flavor} {name} on {text:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn buckets_are_build_buckets() {
        let edges = bucket_edges(0.0, 79.0, 40);
        assert_eq!(edges.len(), 41);
        assert_eq!(edges[1], 2.0);
        let edges = bucket_edges(0.0, 0.0, 40);
        assert_eq!(edges[1], 0.025);
    }
}
