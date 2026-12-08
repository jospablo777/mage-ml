//! Data files of a project as Column Atlas tables (F1). Parquet and Arrow IPC files are
//! read as they are; text formats (CSV, TSV, JSON lines) are converted once to Parquet,
//! streamed, so every later query reads by column instead of parsing the text again.
//!
//! A CSV's types come from its first INFER_ROWS rows. When a later value does not fit (a
//! "N/A" after thousands of numbers), the file is read again with every column as text and
//! the result says why: a value is never turned into a null without a word.

use std::path::Path;
use std::sync::Arc;

use polars::prelude::*;
use serde_json::{json, Value};

use crate::error::{guarded, AtlasError};

pub const INFER_ROWS: usize = 10_000;
const ROW_GROUP_ROWS: usize = 128 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextFormat {
    Csv(u8),
    JsonLines,
}

/// The text format of a file by its extension; None for Parquet, Arrow and the rest.
pub fn text_format(path: &str) -> Option<TextFormat> {
    let lower = path.to_ascii_lowercase();
    if lower.ends_with(".csv") {
        Some(TextFormat::Csv(b','))
    } else if lower.ends_with(".tsv") || lower.ends_with(".tab") {
        Some(TextFormat::Csv(b'\t'))
    } else if lower.ends_with(".jsonl") || lower.ends_with(".ndjson") {
        Some(TextFormat::JsonLines)
    } else {
        None
    }
}

fn scan(source: &str, format: TextFormat, all_text: bool) -> PolarsResult<LazyFrame> {
    let path = PlRefPath::from(source);
    match format {
        TextFormat::Csv(separator) => LazyCsvReader::new(path)
            .with_separator(separator)
            .with_has_header(true)
            // 0 rows of inference reads every column as text.
            .with_infer_schema_length(Some(if all_text { 0 } else { INFER_ROWS }))
            .with_try_parse_dates(!all_text)
            .with_missing_is_null(true)
            .with_raise_if_empty(false)
            .finish(),
        TextFormat::JsonLines => LazyJsonLineReader::new(path)
            .with_infer_schema_length(std::num::NonZeroUsize::new(INFER_ROWS))
            .finish(),
    }
}

fn write(frame: LazyFrame, target: &str) -> PolarsResult<()> {
    let options = ParquetWriteOptions {
        compression: ParquetCompression::Zstd(None),
        row_group_size: Some(ROW_GROUP_ROWS),
        ..Default::default()
    };
    frame
        .sink(
            SinkDestination::File {
                target: SinkTarget::Path(PlRefPath::from(target)),
            },
            FileWriteFormat::Parquet(Arc::new(options)),
            UnifiedSinkArgs::default(),
        )?
        .collect_with_engine(Engine::Streaming)?;
    Ok(())
}

/// Converts `source` to a Parquet file at `target`, written to `target.partial` first and
/// renamed, so a half-written file is never read. The answer: {"as_text": null} or
/// {"as_text": "<why every column was read as text>"}.
pub fn convert_text_table(source: &str, target: &str) -> Result<Value, AtlasError> {
    guarded(source, || convert_unguarded(source, target)).map_err(|e| e.without_path(target))
}

fn convert_unguarded(source: &str, target: &str) -> Result<Value, AtlasError> {
    let Some(format) = text_format(source) else {
        return Err(AtlasError::invalid(
            "Only CSV, TSV and JSON lines files are converted",
        ));
    };
    if !Path::new(source).is_file() {
        return Err(AtlasError::invalid("The file does not exist"));
    }
    let partial = format!("{target}.partial");
    let attempt = |all_text: bool| -> Result<(), AtlasError> {
        let _ = std::fs::remove_file(&partial);
        let result = scan(source, format, all_text).and_then(|frame| write(frame, &partial));
        result.map_err(|error| AtlasError::from(error).without_path(source))
    };
    let mut as_text = None;
    if let Err(error) = attempt(false) {
        let retry = matches!(format, TextFormat::Csv(_)) && attempt(true).is_ok();
        if !retry {
            let _ = std::fs::remove_file(&partial);
            return Err(AtlasError::invalid(describe(error.message())));
        }
        as_text = Some(describe(error.message()));
    }
    std::fs::rename(&partial, target)
        .map_err(|error| AtlasError::engine(format!("The converted file was not kept: {error}")))?;
    Ok(json!({ "as_text": as_text }))
}

/// Polars' message, first line, without its hints.
fn describe(message: &str) -> String {
    let first = message.lines().next().unwrap_or(message).trim();
    let text: String = first.chars().take(400).collect();
    if text.is_empty() {
        "The file could not be read".to_string()
    } else {
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_by_extension() {
        assert_eq!(text_format("a/B.CSV"), Some(TextFormat::Csv(b',')));
        assert_eq!(text_format("x.tsv"), Some(TextFormat::Csv(b'\t')));
        assert_eq!(text_format("x.ndjson"), Some(TextFormat::JsonLines));
        assert_eq!(text_format("x.parquet"), None);
        assert_eq!(text_format("x.csv.gz"), None);
    }

    #[test]
    fn describe_keeps_the_first_line() {
        assert_eq!(describe("bad value\n\nHint: try this"), "bad value");
        assert_eq!(describe(""), "The file could not be read");
    }
}
