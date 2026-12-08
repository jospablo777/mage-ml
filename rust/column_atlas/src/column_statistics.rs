//! The statistics of one column in the output analysis (`StatisticsCalculator` in
//! `mage_ai/data_cleaner/statistics/calculator.py`), with the values pandas gives: numpy's
//! sums, pandas' variance and skew, quantiles by numpy's 'nearest', value counts by count
//! with ties in order of first appearance, keys as Python's `str` writes them.

use polars::prelude::*;
use serde_json::{json, Value};

use crate::cleaner::{
    cached_flavored_pattern, engine, float_json, max_min, median, numpy_sum, numpy_sum_ints,
    python_space, text_statistics_of,
};
use crate::error::AtlasError;

const VALUE_COUNT_LIMIT: usize = 20;
const OUTLIER_SAMPLE_COUNT: usize = 100;
const OUTLIER_ZSCORE_THRESHOLD: f64 = 3.0;
const INVALID_VALUE_SAMPLE_COUNT: usize = 100;
/// `mage_ai.shared.constants.SAMPLE_SIZE`: invalid rows past it are not listed.
const SAMPLE_SIZE: usize = 1000;

/// Python's `repr` of a float: the shortest text that reads back the same, fixed between
/// 1e-4 and 1e16, else with an exponent of at least two digits.
pub fn python_float_repr(value: f64) -> String {
    if value.is_nan() {
        return "nan".into();
    }
    if value.is_infinite() {
        return if value > 0.0 { "inf" } else { "-inf" }.into();
    }
    if value == 0.0 {
        return if value.is_sign_negative() {
            "-0.0"
        } else {
            "0.0"
        }
        .into();
    }
    // Rust's shortest digits, as "d.ddde-x".
    let scientific = format!("{:e}", value.abs());
    // `{:e}` always writes "<mantissa>e<exponent>".
    let Some((mantissa, exponent)) = scientific.split_once('e') else {
        return scientific;
    };
    let Ok(exponent) = exponent.parse::<i32>() else {
        return scientific;
    };
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let sign = if value < 0.0 { "-" } else { "" };
    if (-4..16).contains(&exponent) {
        let text = if exponent >= 0 {
            let point = exponent.unsigned_abs() as usize + 1;
            if digits.len() <= point {
                format!("{digits}{}.0", "0".repeat(point - digits.len()))
            } else {
                format!("{}.{}", &digits[..point], &digits[point..])
            }
        } else {
            format!(
                "0.{}{digits}",
                "0".repeat(exponent.unsigned_abs() as usize - 1)
            )
        };
        format!("{sign}{text}")
    } else {
        let mantissa = if digits.len() > 1 {
            format!("{}.{}", &digits[..1], &digits[1..])
        } else {
            digits
        };
        let exponent_sign = if exponent < 0 { '-' } else { '+' };
        format!("{sign}{mantissa}e{exponent_sign}{:02}", exponent.abs())
    }
}

/// A timestamp as nanoseconds since the epoch (i128: microsecond columns reach past 2262).
fn timestamp_text(nanos: i128, separator: char) -> Option<String> {
    let seconds = nanos.div_euclid(1_000_000_000);
    let sub = u32::try_from(nanos.rem_euclid(1_000_000_000)).ok()?;
    let time = chrono::DateTime::from_timestamp(i64::try_from(seconds).ok()?, sub)?;
    let naive = time.naive_utc();
    let year = chrono::Datelike::year(&naive);
    // pandas pads years below 1000 its own way: Python decides.
    if !(1000..=9999).contains(&year) {
        return None;
    }
    let fraction = if !sub.is_multiple_of(1000) {
        format!(".{sub:09}")
    } else if sub != 0 {
        format!(".{:06}", sub / 1000)
    } else {
        String::new()
    };
    Some(format!(
        "{}{separator}{}{fraction}+00:00",
        naive.format("%Y-%m-%d"),
        naive.format("%H:%M:%S")
    ))
}

/// A column, nulls apart.
enum Column<'a> {
    Int(Vec<i64>),
    Float(Vec<f64>),
    Bool(Vec<bool>),
    Text(Vec<Option<&'a str>>),
    /// Nanoseconds since the epoch, UTC.
    Time(Vec<Option<i128>>),
}

/// A value of a column, typed as Python holds it.
#[derive(Clone, Copy)]
enum Item<'a> {
    Int(i64),
    Float(f64),
    Bool(bool),
    Text(&'a str),
    Time(i128),
    Null,
}

impl Item<'_> {
    /// `str(value)` (value-count keys).
    fn key(&self, null_key: &str) -> Option<String> {
        Some(match self {
            Item::Int(v) => v.to_string(),
            Item::Float(v) => python_float_repr(*v),
            Item::Bool(v) => if *v { "True" } else { "False" }.into(),
            Item::Text(v) => v.to_string(),
            Item::Time(v) => timestamp_text(*v, ' ')?,
            Item::Null => null_key.to_string(),
        })
    }

    fn json(&self) -> Option<Value> {
        Some(match self {
            Item::Int(v) => Value::from(*v),
            Item::Float(v) => float_json(*v),
            Item::Bool(v) => Value::from(*v),
            Item::Text(v) => Value::from(*v),
            Item::Time(v) => Value::from(timestamp_text(*v, 'T')?),
            Item::Null => Value::Null,
        })
    }

    /// Python's truth value (`if mode`).
    fn truthy(&self) -> bool {
        match self {
            Item::Int(v) => *v != 0,
            Item::Float(v) => *v != 0.0,
            Item::Bool(v) => *v,
            Item::Text(v) => !v.is_empty(),
            Item::Time(_) => true,
            Item::Null => false,
        }
    }
}

/// A hashable identity of a value: floats by bits, -0.0 as 0.0.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Identity<'a> {
    Int(i64),
    Float(u64),
    Bool(bool),
    Text(&'a str),
    Time(i128),
    Null,
}

impl<'a> Column<'a> {
    fn from_series(series: &'a Series) -> Result<Self, AtlasError> {
        let unsupported = || {
            AtlasError::Invalid(format!(
                "statistics do not take a {} column",
                series.dtype()
            ))
        };
        Ok(match series.dtype() {
            DataType::Int64 if series.null_count() == 0 => {
                Column::Int(series.i64().map_err(engine)?.into_no_null_iter().collect())
            }
            DataType::Float64 => Column::Float(
                series
                    .f64()
                    .map_err(engine)?
                    .iter()
                    .map(|v| v.unwrap_or(f64::NAN))
                    .collect(),
            ),
            DataType::Boolean if series.null_count() == 0 => {
                Column::Bool(series.bool().map_err(engine)?.iter().flatten().collect())
            }
            DataType::String => Column::Text(series.str().map_err(engine)?.iter().collect()),
            DataType::Datetime(unit, _) => {
                let to_nanos: i128 = match unit {
                    TimeUnit::Nanoseconds => 1,
                    TimeUnit::Microseconds => 1_000,
                    TimeUnit::Milliseconds => 1_000_000,
                };
                Column::Time(
                    series
                        .to_physical_repr()
                        .i64()
                        .map_err(engine)?
                        .iter()
                        .map(|v| v.map(|v| i128::from(v) * to_nanos))
                        .collect(),
                )
            }
            _ => return Err(unsupported()),
        })
    }

    fn len(&self) -> usize {
        match self {
            Column::Int(v) => v.len(),
            Column::Float(v) => v.len(),
            Column::Bool(v) => v.len(),
            Column::Text(v) => v.len(),
            Column::Time(v) => v.len(),
        }
    }

    fn item(&self, row: usize) -> Item<'a> {
        match self {
            Column::Int(v) => Item::Int(v[row]),
            Column::Float(v) if v[row].is_nan() => Item::Null,
            Column::Float(v) => Item::Float(v[row]),
            Column::Bool(v) => Item::Bool(v[row]),
            Column::Text(v) => v[row].map_or(Item::Null, Item::Text),
            Column::Time(v) => v[row].map_or(Item::Null, Item::Time),
        }
    }
}

fn identity<'a>(item: &Item<'a>) -> Identity<'a> {
    match *item {
        Item::Int(v) => Identity::Int(v),
        Item::Float(v) => Identity::Float(if v == 0.0 { 0.0f64 } else { v }.to_bits()),
        Item::Bool(v) => Identity::Bool(v),
        Item::Text(v) => Identity::Text(v),
        Item::Time(v) => Identity::Time(v),
        Item::Null => Identity::Null,
    }
}

/// Value counts of the items: (first item of each value, count), by count, ties in order
/// of first appearance.
fn value_counts<'a>(items: impl Iterator<Item = Item<'a>>) -> Vec<(Item<'a>, u64)> {
    let mut index: PlHashMap<Identity<'a>, usize> = PlHashMap::default();
    let mut counts: Vec<(Item<'a>, u64)> = Vec::new();
    for item in items {
        if let Some(&position) = index.get(&identity(&item)) {
            counts[position].1 += 1;
        } else {
            index.insert(identity(&item), counts.len());
            counts.push((item, 1));
        }
    }
    counts.sort_by_key(|(_, count)| std::cmp::Reverse(*count));
    counts
}

fn keyed_counts(counts: &[(Item, u64)], null_key: &str) -> Option<Value> {
    let pairs: Option<Vec<Value>> = counts
        .iter()
        .take(VALUE_COUNT_LIMIT)
        .map(|(item, count)| Some(json!([item.key(null_key)?, count])))
        .collect();
    pairs.map(Value::from)
}

/// The index numpy's 'nearest' method takes for quantile `q` of `n` sorted values: the
/// virtual index (n - 1) * q rounded half to even.
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "q is in 0..=1, so the floored virtual index is in 0..n"
)]
fn nearest_index(n: usize, q: f64) -> usize {
    let virtual_index = (n - 1) as f64 * q;
    let below = virtual_index.floor();
    let gamma = virtual_index - below;
    let below = below as usize;
    let index = if gamma > 0.5 || (gamma == 0.5 && below % 2 == 1) {
        below + 1
    } else {
        below
    };
    index.min(n - 1)
}

/// pandas' variance (nanvar, ddof 1) of float values with no NaN.
fn variance(values: &[f64]) -> f64 {
    let count = values.len() as f64;
    if count <= 1.0 {
        return f64::NAN;
    }
    let average = numpy_sum(values) / count;
    let squares: Vec<f64> = values
        .iter()
        .map(|v| (average - v) * (average - v))
        .collect();
    numpy_sum(&squares) / (count - 1.0)
}

/// pandas' skew (nanskew) of float values with no NaN.
fn skew(values: &[f64]) -> f64 {
    let count = values.len() as f64;
    let mean = numpy_sum(values) / count;
    let adjusted: Vec<f64> = values.iter().map(|v| v - mean).collect();
    let adjusted2: Vec<f64> = adjusted.iter().map(|a| a * a).collect();
    let adjusted3: Vec<f64> = adjusted2
        .iter()
        .zip(&adjusted)
        .map(|(a2, a)| a2 * a)
        .collect();
    let mut m2 = numpy_sum(&adjusted2);
    let mut m3 = numpy_sum(&adjusted3);
    let max_abs = values.iter().fold(0.0f64, |max, v| max.max(v.abs()));
    let tolerance = f64::EPSILON * max_abs;
    if m2.abs() < tolerance.powf(2.0) * count {
        m2 = 0.0;
    }
    if m3.abs() < tolerance.powf(3.0) * count {
        m3 = 0.0;
    }
    let result = (count * (count - 1.0).powf(0.5) / (count - 2.0)) * (m3 / m2.powf(1.5));
    if count < 3.0 {
        f64::NAN
    } else if m2 == 0.0 {
        0.0
    } else {
        result
    }
}

/// The first and third quartiles by numpy's 'nearest', typed as the column, and the box
/// plot's fences 1.5 interquartile ranges beyond them.
fn quartiles(column: &Column, floats: &[f64]) -> (Item<'static>, Item<'static>, f64, f64) {
    let count = floats.len();
    if let Column::Int(v) = column {
        let mut sorted = v.clone();
        sorted.sort_unstable();
        let q1 = sorted[nearest_index(count, 0.25)];
        let q3 = sorted[nearest_index(count, 0.75)];
        let iqr = q3.wrapping_sub(q1) as f64;
        (
            Item::Int(q1),
            Item::Int(q3),
            q1 as f64 - 1.5 * iqr,
            q3 as f64 + 1.5 * iqr,
        )
    } else {
        let mut sorted = floats.to_vec();
        sorted.sort_unstable_by(f64::total_cmp);
        let q1 = sorted[nearest_index(count, 0.25)];
        let q3 = sorted[nearest_index(count, 0.75)];
        let iqr = q3 - q1;
        (
            Item::Float(q1),
            Item::Float(q3),
            q1 - 1.5 * iqr,
            q3 + 1.5 * iqr,
        )
    }
}

/// The box plot: up to 20 distinct values beyond the fences, the whiskers (the smallest
/// and largest value inside them), the quartiles and the median.
fn box_plot(
    column: &Column,
    floats: &[f64],
    items: &[Item],
    (first, third): (&Item, &Item),
    (lower, upper): (f64, f64),
    middle: f64,
    (min, max): (Value, Value),
) -> Option<Value> {
    let outside = |x: f64| x <= lower || x >= upper;
    let mut seen: PlHashSet<Identity> = PlHashSet::default();
    let mut box_outliers: Vec<Value> = Vec::new();
    let mut inside: Vec<usize> = Vec::new();
    for (index, (x, item)) in floats.iter().zip(items).enumerate() {
        if outside(*x) {
            if seen.insert(identity(item)) && box_outliers.len() < OUTLIER_SAMPLE_COUNT {
                box_outliers.push(item.json()?);
            }
        } else {
            inside.push(index);
        }
    }
    let (box_min, box_max) = if seen.is_empty() {
        (min, max)
    } else if inside.is_empty() {
        (Value::Null, Value::Null)
    } else if let Column::Int(v) = column {
        (
            Value::from(inside.iter().map(|&i| v[i]).min()?),
            Value::from(inside.iter().map(|&i| v[i]).max()?),
        )
    } else {
        let kept: Vec<f64> = inside.iter().map(|&i| floats[i]).collect();
        let (max, min) = max_min(&kept);
        (float_json(min), float_json(max))
    };
    Some(json!([
        ["outliers", box_outliers],
        ["min", box_min],
        ["first_quartile", first.json()?],
        ["median", float_json(middle)],
        ["third_quartile", third.json()?],
        ["max", box_max],
    ]))
}

/// Whether Rust computes the statistics of this column and type (else Python does).
fn supported(column: &Column, column_type: &str, pattern: Option<&str>) -> bool {
    matches!(
        (column, column_type),
        (
            Column::Int(_) | Column::Float(_),
            "number" | "number_with_decimals"
        ) | (
            Column::Int(_) | Column::Float(_) | Column::Bool(_) | Column::Text(_),
            "category" | "category_high_cardinality" | "true_or_false",
        ) | (Column::Text(_), "text")
            | (Column::Time(_), "datetime")
    ) || (matches!(column, Column::Text(_))
        && matches!(column_type, "email" | "phone_number" | "zip_code")
        && pattern.is_some())
}

/// `max(null_seq_gen(...))`: a run of nulls after a value counts its length, a leading
/// run one less; all nulls count every row.
fn max_null_seq(items: &[Item], count: usize) -> i64 {
    if count == 0 {
        i64::try_from(items.len()).unwrap_or(i64::MAX)
    } else {
        let mut previous = -1i64;
        let mut max = i64::MIN;
        for item in items {
            previous = if matches!(item, Item::Null) {
                previous + 1
            } else {
                0
            };
            max = max.max(previous);
        }
        max
    }
}

/// `find_syntax_errors`: per row, whether a text value does not match its type's pattern
/// and does not start with the placeholders 'invalid' or 'missing'.
fn invalid_values(
    column: &Column,
    pattern: Option<&str>,
    python_flavor: bool,
) -> Result<Vec<bool>, AtlasError> {
    let mut invalid = vec![false; column.len()];
    if let (Some(pattern), Column::Text(values)) = (pattern, column) {
        let regex = cached_flavored_pattern(pattern, python_flavor)?;
        for (row, value) in values.iter().enumerate() {
            if let Some(text) = value {
                invalid[row] = !regex.is_match(text)
                    && !text.starts_with("invalid")
                    && !text.starts_with("missing");
            }
        }
    }
    Ok(invalid)
}

/// The email domains of the valid values: `str.extract(r'\@([^\s]*)')`, after the first
/// '@' up to whitespace; none without an '@'.
fn domain_distribution(
    items: &[Item],
    invalid: &[bool],
    python_flavor: bool,
    null_key: &str,
) -> Option<Value> {
    let space = |c: char| {
        if python_flavor {
            python_space(c)
        } else {
            matches!(c, '\t' | '\n' | '\x0c' | '\r' | ' ')
        }
    };
    let domains = items
        .iter()
        .enumerate()
        .filter_map(|(row, item)| match item {
            Item::Text(text) if !invalid[row] => text.find('@').map(|at| {
                let rest = &text[at + 1..];
                Item::Text(&rest[..rest.find(space).unwrap_or(rest.len())])
            }),
            _ => None,
        });
    keyed_counts(&value_counts(domains), null_key)
}

/// The invalid values (none for the types and dtypes without a pattern check): their
/// count, samples, rows and distribution, then completeness, validity and quality.
fn quality_pairs(
    items: &[Item],
    invalid: &[bool],
    null_count: usize,
    null_key: &str,
) -> Option<Vec<(String, Value)>> {
    let mut out: Vec<(String, Value)> = Vec::new();
    let invalid_rows: Vec<usize> = (0..items.len()).filter(|&row| invalid[row]).collect();
    let invalid_items = || invalid_rows.iter().map(|&row| items[row]);
    out.push((
        "invalid_value_count".into(),
        Value::from(invalid_rows.len()),
    ));
    let samples = invalid_items()
        .take(INVALID_VALUE_SAMPLE_COUNT)
        .map(|item| item.json())
        .collect::<Option<Vec<_>>>()?;
    out.push(("invalid_values".into(), Value::from(samples)));
    out.push((
        "invalid_indices".into(),
        Value::from(
            invalid_rows
                .iter()
                .copied()
                .filter(|&row| row <= SAMPLE_SIZE)
                .collect::<Vec<_>>(),
        ),
    ));
    let distribution = keyed_counts(&value_counts(invalid_items()), null_key)?;
    out.push(("invalid_value_distribution".into(), distribution));
    let invalid_rate = invalid_rows.len() as f64 / items.len() as f64;
    out.push(("invalid_value_rate".into(), float_json(invalid_rate)));
    let completeness = 1.0 - null_count as f64 / items.len() as f64;
    out.push(("completeness".into(), float_json(completeness)));
    let validity = completeness - invalid_rate;
    out.push(("validity".into(), float_json(validity)));
    out.push((
        "quality".into(),
        Value::from(if validity >= 0.8 { "Good" } else { "Bad" }),
    ));
    Some(out)
}

/// The mode and its ratio. Python takes the first value not in `[None, np.nan]` (when
/// `skip_null`), looking at most `count_unique` far.
fn mode_pairs(
    counts: &[(Item, u64)],
    count_unique: usize,
    skip_null: bool,
) -> Option<Vec<(String, Value)>> {
    let candidates = &counts[..count_unique.min(counts.len())];
    let start = if skip_null {
        candidates
            .iter()
            .take_while(|(item, _)| matches!(item, Item::Null))
            .count()
    } else {
        0
    };
    let total: u64 = counts.iter().map(|(_, c)| c).sum();
    let (mode, ratio) = match candidates.get(start) {
        None => (Value::Null, Value::from(0)),
        Some(&(item, mode_count)) => (
            item.json()?,
            if item.truthy() || matches!(item, Item::Null) {
                float_json(mode_count as f64 / total as f64)
            } else {
                Value::from(0)
            },
        ),
    };
    Some(vec![("mode".into(), mode), ("mode_ratio".into(), ratio)])
}

/// The latest, middle and earliest timestamps of a datetime column, as pandas prints them.
fn time_pairs(values: &[Option<i128>]) -> Option<[(String, Value); 3]> {
    let mut sorted: Vec<i128> = values.iter().flatten().copied().collect();
    sorted.sort_unstable();
    let text = |v: Option<&i128>| v.and_then(|&v| timestamp_text(v, 'T')).map(Value::from);
    let (Some(max), Some(middle), Some(min)) = (
        text(sorted.last()),
        text(sorted.get(sorted.len() / 2)),
        text(sorted.first()),
    ) else {
        return None;
    };
    Some([
        ("max".into(), max),
        ("median".into(), middle),
        ("min".into(), min),
    ])
}

/// Number statistics: the keys after the head, in Python's order.
fn number_statistics(column: &Column, size: usize, out: &mut Vec<(String, Value)>) -> Option<()> {
    let mut push = |key: &str, value: Value| out.push((key.to_string(), value));
    // Values as f64 for the float formulas, and typed items in row order.
    let (floats, items): (Vec<f64>, Vec<Item>) = match column {
        Column::Int(v) => (
            v.iter().map(|&x| x as f64).collect(),
            v.iter().map(|&x| Item::Int(x)).collect(),
        ),
        Column::Float(v) => {
            let present: Vec<f64> = v.iter().copied().filter(|x| !x.is_nan()).collect();
            (
                present.clone(),
                present.into_iter().map(Item::Float).collect(),
            )
        }
        _ => return None,
    };
    let count = floats.len();
    let average = match column {
        Column::Int(v) => numpy_sum_ints(v) / count as f64,
        _ => numpy_sum(&floats) / count as f64,
    };
    let (max, min, sum) = if let Column::Int(v) = column {
        (
            Value::from(*v.iter().max()?),
            Value::from(*v.iter().min()?),
            Value::from(v.iter().fold(0i64, |s, x| s.wrapping_add(*x))),
        )
    } else {
        let (max, min) = max_min(&floats);
        (
            float_json(max),
            float_json(min),
            float_json(numpy_sum(&floats)),
        )
    };
    let middle = median(floats.clone());
    let std = variance(&floats).sqrt();
    push("average", float_json(average));
    push("max", max.clone());
    push("median", float_json(middle));
    push("min", min.clone());
    push("sum", sum);
    push("skew", float_json(skew(&floats)));
    push("std", float_json(std));
    if std == 0.0 {
        push("outlier_count", Value::from(0));
    } else {
        let outliers: Vec<&Item> = floats
            .iter()
            .zip(&items)
            .filter(|(x, _)| ((*x - average) / std).abs() >= OUTLIER_ZSCORE_THRESHOLD)
            .map(|(_, item)| item)
            .collect();
        push("outlier_count", Value::from(outliers.len()));
        push(
            "outlier_ratio",
            float_json(outliers.len() as f64 / size as f64),
        );
        push(
            "outliers",
            Value::from(
                outliers
                    .iter()
                    .take(OUTLIER_SAMPLE_COUNT)
                    .map(|item| item.json())
                    .collect::<Option<Vec<_>>>()?,
            ),
        );
    }
    let (first, third, lower, upper) = quartiles(column, &floats);
    push(
        "box_plot_data",
        box_plot(
            column,
            &floats,
            &items,
            (&first, &third),
            (lower, upper),
            middle,
            (min, max),
        )?,
    );
    Some(())
}

/// `StatisticsCalculator.__statistics_overview` for one column of the types this kernel
/// takes: number columns (int64, float64), categories and true-or-false (int64, float64,
/// bool, text), text and datetime columns. JSON `[[name, value], ...]` in Python's order;
/// the names Python keeps as dicts (`value_counts`, `box_plot_data`, ...) hold
/// `[[key, value], ...]`. None when Python has to compute them.
///
/// `null_key` is `str()` of the column's null as value counts show it (`'nan'`, `'None'`,
/// `'NaT'`); `mode_skips_null` whether `null in [None, np.nan]` holds for it. Email, phone
/// number and zip code text columns take their type's `pattern`, matched as pandas
/// matches it (Python's `re` when `python_flavor`, else pyarrow's RE2).
pub fn column_statistics(
    series: &Series,
    column_type: &str,
    null_key: &str,
    mode_skips_null: bool,
    pattern: Option<&str>,
    python_flavor: bool,
) -> Result<Option<String>, AtlasError> {
    let column = Column::from_series(series)?;
    let size = column.len();
    if size == 0 {
        return Ok(None);
    }
    // numpy picks either zero for quartiles, minimums and maximums by its partition and
    // the platform: a column holding -0.0 runs Python.
    if let Column::Float(values) = &column {
        if values.iter().any(|v| *v == 0.0 && v.is_sign_negative()) {
            return Ok(None);
        }
    }
    let number = matches!(column_type, "number" | "number_with_decimals");
    let supported = supported(&column, column_type, pattern);
    if !supported {
        return Ok(None);
    }
    let items: Vec<Item> = (0..size).map(|row| column.item(row)).collect();
    let all_counts = value_counts(items.iter().copied());
    let null_count = items.iter().filter(|i| matches!(i, Item::Null)).count();
    let count = size - null_count;
    let count_unique = all_counts.len() - usize::from(null_count > 0);

    let mut out: Vec<(String, Value)> = Vec::new();
    out.push(("count".into(), Value::from(count)));
    out.push(("count_distinct".into(), Value::from(count_unique)));
    out.push(("null_value_count".into(), Value::from(null_count)));
    let Some(counts_json) = keyed_counts(&all_counts, null_key) else {
        return Ok(None);
    };
    out.push(("value_counts".into(), counts_json));
    out.push((
        "null_value_rate".into(),
        float_json(null_count as f64 / size as f64),
    ));
    out.push((
        "unique_value_rate".into(),
        float_json(count_unique as f64 / size as f64),
    ));
    let max_null_seq = max_null_seq(&items, count);
    out.push(("max_null_seq".into(), Value::from(max_null_seq)));

    let invalid = invalid_values(&column, pattern, python_flavor)?;

    let mut date_counts: Option<Vec<(Item, u64)>> = None;
    if count > 0 {
        if number {
            if number_statistics(&column, size, &mut out).is_none() {
                return Ok(None);
            }
        } else if let Column::Time(values) = &column {
            let Some(pairs) = time_pairs(values) else {
                return Ok(None);
            };
            out.extend(pairs);
            date_counts = Some(value_counts(
                items.iter().copied().filter(|i| !matches!(i, Item::Null)),
            ));
        } else if column_type == "email" {
            let Some(json) = domain_distribution(&items, &invalid, python_flavor, null_key) else {
                return Ok(None);
            };
            out.push(("domain_distribution".into(), json));
        } else if column_type == "text" {
            let Column::Text(values) = &column else {
                return Ok(None);
            };
            let present: Vec<&str> = values.iter().flatten().copied().collect();
            let Some(text) = text_statistics_of(&present) else {
                return Ok(None);
            };
            for (key, value) in text.pairs() {
                out.push((key.to_string(), value));
            }
        }
    }

    if !number {
        let counts = match &date_counts {
            Some(dates) => {
                // The value counts of the dates replace the first (same place in the dict).
                let Some(json) = keyed_counts(dates, null_key) else {
                    return Ok(None);
                };
                out[3].1 = json;
                dates
            }
            None => &all_counts,
        };
        let skip_null = date_counts.is_some() || mode_skips_null;
        let Some(mode) = mode_pairs(counts, count_unique, skip_null) else {
            return Ok(None);
        };
        out.extend(mode);
    }

    let Some(quality) = quality_pairs(&items, &invalid, null_count, null_key) else {
        return Ok(None);
    };
    out.extend(quality);
    serde_json::to_string(&out).map(Some).map_err(engine)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn floats_print_as_python_prints_them() {
        for (value, text) in [
            (0.1, "0.1"),
            (1e-7, "1e-07"),
            (1e16, "1e+16"),
            (1e15, "1000000000000000.0"),
            (100.0, "100.0"),
            (0.0001, "0.0001"),
            (0.00001, "1e-05"),
            (-2.5, "-2.5"),
            (123_456_789.123, "123456789.123"),
            (1.5e300, "1.5e+300"),
            (5e-324, "5e-324"),
            (f64::NAN, "nan"),
            (-0.0, "-0.0"),
        ] {
            assert_eq!(python_float_repr(value), text);
        }
    }

    #[test]
    fn nearest_quantiles_round_half_to_even() {
        assert_eq!(nearest_index(6, 0.25), 1);
        assert_eq!(nearest_index(6, 0.75), 4);
        assert_eq!(nearest_index(3, 0.25), 0);
        assert_eq!(nearest_index(3, 0.75), 2);
        assert_eq!(nearest_index(1, 0.75), 0);
    }

    #[test]
    fn timestamps_print_as_pandas_prints_them() {
        let second = 1_767_225_600i128 * 1_000_000_000;
        assert_eq!(
            timestamp_text(second, ' ').unwrap(),
            "2026-01-01 00:00:00+00:00"
        );
        assert_eq!(
            timestamp_text(second + 123_456_000, 'T').unwrap(),
            "2026-01-01T00:00:00.123456+00:00"
        );
        assert_eq!(
            timestamp_text(second + 1, 'T').unwrap(),
            "2026-01-01T00:00:00.000000001+00:00"
        );
    }
}
