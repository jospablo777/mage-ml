//! pandas Period columns, which files store as Arrow's `pandas.period` extension: an int64
//! count of periods since 1970 that Polars loads as plain integers. The table showed a month
//! of 2026-01 as 672 and called it Int64 (I-1000). The file's `pandas` metadata names each
//! column's frequency (`"numpy_type": "period[M]"`); these expressions turn the counts back
//! into what pandas shows: text for years, quarters, months and weeks, dates for days, and
//! times for hours and shorter, so sorting, filters and summaries see the values themselves.

use polars::prelude::*;

/// The Period columns of a file's `pandas` metadata, with their frequency (`M`, `Q-DEC`).
pub fn period_columns(pandas_metadata: &str) -> Vec<(String, String)> {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(pandas_metadata) else {
        return Vec::new();
    };
    let Some(columns) = value.get("columns").and_then(|columns| columns.as_array()) else {
        return Vec::new();
    };
    columns
        .iter()
        .filter_map(|column| {
            let name = column.get("name")?.as_str()?;
            let kind = column.get("numpy_type")?.as_str()?;
            let freq = kind.strip_prefix("period[")?.strip_suffix(']')?;
            Some((name.to_string(), freq.to_string()))
        })
        .collect()
}

/// floor(value / by) and value - by * floor(value / by): periods before 1970 count down.
fn floor_div_mod(value: Expr, by: i64) -> (Expr, Expr) {
    let quotient = value.clone().floor_div(lit(by));
    let remainder = value - quotient.clone() * lit(by);
    (quotient, remainder)
}

fn two_digits(value: Expr) -> Expr {
    when(value.clone().lt(lit(10)))
        .then(concat_str(
            [lit("0"), value.clone().cast(DataType::String)],
            "",
            false,
        ))
        .otherwise(value.cast(DataType::String))
}

fn date_of_days(days: Expr) -> Expr {
    days.cast(DataType::Int32).cast(DataType::Date)
}

/// Days from 1970-01-01 to the last day of week `ordinal` for an anchor (W-SUN ends on
/// Sunday), as pandas counts them.
fn week_end_offset(anchor: &str) -> Option<i64> {
    Some(match anchor {
        "SUN" => -4,
        "MON" => -3,
        "TUE" => -2,
        "WED" => -1,
        "THU" => 0,
        "FRI" => 1,
        "SAT" => 2,
        _ => return None,
    })
}

/// The expression that shows column `name` of frequency `freq` as pandas does, or None for
/// a frequency it does not know (the column stays as stored).
pub fn period_expr(name: &str, freq: &str) -> Option<Expr> {
    let ordinal = col(name).cast(DataType::Int64);
    let base = freq.split('-').next().unwrap_or(freq);
    let anchor = freq.split_once('-').map(|(_, anchor)| anchor);
    let unit = |micros: i64| {
        Some(
            (ordinal.clone() * lit(micros))
                .cast(DataType::Datetime(TimeUnit::Microseconds, None))
                .alias(name),
        )
    };
    let expr = match base {
        "Y" | "A" | "AS" | "YS" => (lit(1970i64) + ordinal.clone()).cast(DataType::String),
        "Q" | "QS" => {
            let (years, quarter) = floor_div_mod(ordinal.clone(), 4);
            concat_str(
                [
                    (lit(1970i64) + years).cast(DataType::String),
                    lit("Q"),
                    (quarter + lit(1i64)).cast(DataType::String),
                ],
                "",
                false,
            )
        }
        "M" | "MS" => {
            let (years, month) = floor_div_mod(ordinal.clone(), 12);
            concat_str(
                [
                    (lit(1970i64) + years).cast(DataType::String),
                    lit("-"),
                    two_digits(month + lit(1i64)),
                ],
                "",
                false,
            )
        }
        "W" => {
            let offset = week_end_offset(anchor.unwrap_or("SUN"))?;
            let end = ordinal.clone() * lit(7i64) + lit(offset);
            let start = end.clone() - lit(6i64);
            concat_str(
                [
                    date_of_days(start).cast(DataType::String),
                    lit("/"),
                    date_of_days(end).cast(DataType::String),
                ],
                "",
                false,
            )
        }
        "D" => date_of_days(ordinal.clone()),
        "B" => {
            // Weekdays counted from Thursday 1970-01-01: from Monday 1969-12-29, five a week.
            let (weeks, day) = floor_div_mod(ordinal.clone() + lit(3i64), 5);
            date_of_days(lit(-3i64) + weeks * lit(7i64) + day)
        }
        "h" | "H" => return unit(3_600_000_000),
        "min" | "T" => return unit(60_000_000),
        "s" | "S" => return unit(1_000_000),
        "ms" | "L" => return unit(1_000),
        "us" | "U" => return unit(1),
        "ns" | "N" => {
            return Some(
                ordinal
                    .cast(DataType::Datetime(TimeUnit::Nanoseconds, None))
                    .alias(name),
            );
        }
        _ => return None,
    };
    Some(expr.alias(name))
}

/// The expressions for every Period column a file's pandas metadata names.
pub fn period_exprs(pandas_metadata: &str) -> Vec<Expr> {
    period_columns(pandas_metadata)
        .iter()
        .filter_map(|(name, freq)| period_expr(name, freq))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shown(freq: &str, ordinals: &[i64]) -> Vec<String> {
        let frame = df!("p" => ordinals).unwrap();
        let out = frame
            .lazy()
            .with_columns([period_expr("p", freq).unwrap()])
            .collect()
            .unwrap();
        let column = out.column("p").unwrap();
        (0..column.len())
            .map(|i| match column.get(i).unwrap() {
                AnyValue::String(text) => text.to_string(),
                AnyValue::StringOwned(text) => text.to_string(),
                other => other.to_string(),
            })
            .collect()
    }

    // The expected strings are pandas 3.0's str(Period(ordinal=..., freq=...)).
    #[test]
    fn periods_show_as_pandas_shows_them() {
        assert_eq!(shown("M", &[672, 0, -1]), ["2026-01", "1970-01", "1969-12"]);
        assert_eq!(
            shown("Q-DEC", &[224, 0, -1]),
            ["2026Q1", "1970Q1", "1969Q4"]
        );
        assert_eq!(shown("Q-JUN", &[226]), ["2026Q3"]);
        assert_eq!(shown("Y-DEC", &[56]), ["2026"]);
        assert_eq!(shown("Y-JUN", &[56]), ["2026"]);
        assert_eq!(
            shown("W-SUN", &[2924, -1]),
            ["2026-01-05/2026-01-11", "1969-12-15/1969-12-21"]
        );
        assert_eq!(shown("W-WED", &[2923]), ["2026-01-01/2026-01-07"]);
        assert_eq!(shown("W-SAT", &[2923]), ["2026-01-04/2026-01-10"]);
        assert_eq!(shown("D", &[20454]), ["2026-01-01"]);
        assert_eq!(
            shown("B", &[0, 1, 2, 4, 14614]),
            [
                "1970-01-01",
                "1970-01-02",
                "1970-01-05",
                "1970-01-07",
                "2026-01-07"
            ],
        );
        assert_eq!(shown("h", &[490_896]), ["2026-01-01 00:00:00"]);
        assert_eq!(shown("min", &[5]), ["1970-01-01 00:05:00"]);
    }

    #[test]
    fn the_columns_and_frequencies_come_from_pandas_metadata() {
        let metadata = r#"{"columns": [
            {"name": "m", "pandas_type": "object", "numpy_type": "period[M]"},
            {"name": "q", "pandas_type": "object", "numpy_type": "period[Q-DEC]"},
            {"name": "n", "pandas_type": "int64", "numpy_type": "int64"}
        ]}"#;
        assert_eq!(
            period_columns(metadata),
            [
                ("m".to_string(), "M".to_string()),
                ("q".to_string(), "Q-DEC".to_string())
            ],
        );
        assert!(period_columns("not json").is_empty());
        assert!(period_expr("x", "C").is_none());
        assert_eq!(period_exprs(metadata).len(), 2);
    }
}
