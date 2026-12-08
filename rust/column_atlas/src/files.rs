//! Data files of a project as Column Atlas tables (F1). Parquet and Arrow IPC files are
//! read as they are; the other formats are converted once to Parquet, so every later query
//! reads by column instead of parsing the file again:
//!
//! - CSV, TSV and JSON lines, streamed; also compressed (`.gz`, `.zst`), decompressed to a
//!   temporary file first, a buffer at a time;
//! - JSON arrays (`[{...}, {...}]`), written out as JSON lines one element at a time, so an
//!   array larger than memory converts too;
//! - Excel workbooks (`.xlsx`, `.xlsm`, `.xlsb`, `.xls`, `.ods`): the first sheet, typed by
//!   column ([`crate::excel`]); a sheet is read whole, as Excel's own limits keep it bounded.
//!
//! A CSV's types come from its first `INFER_ROWS` rows. When a later value does not fit (a
//! "N/A" after thousands of numbers), the file is read again with every column as text and
//! the result says why: a value is never turned into a null without a word.

use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::Path;
use std::sync::Arc;

use polars::prelude::*;
use serde_json::{json, Value};

use crate::engine::has_extension;
use crate::error::{guarded, AtlasError};

pub const INFER_ROWS: usize = 10_000;
/// The most a compressed file may decompress to, in bytes: the server sets it from the
/// conversion cache's budget, so a small file that expands without end (a decompression
/// bomb) cannot fill the disk.
pub const MAX_PLAIN_VARIABLE: &str = "MAGE_COLUMN_ATLAS_MAX_PLAIN_BYTES";
const DEFAULT_MAX_PLAIN_BYTES: u64 = 16 * 1024 * 1024 * 1024;
const ROW_GROUP_ROWS: usize = 128 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextFormat {
    Csv(u8),
    JsonLines,
    /// A JSON array of records: converted to JSON lines first.
    JsonArray,
    /// A workbook: its first sheet.
    Excel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    Gzip,
    Zstd,
}

/// The format of a file the converter reads, by its extension (`data.csv.gz` is a gzipped
/// CSV), and its compression; None for Parquet, Arrow and the rest.
pub fn source_format(path: &str) -> Option<(TextFormat, Option<Compression>)> {
    let (compression, inner) = if has_extension(path, &["gz", "gzip"]) {
        (
            Some(Compression::Gzip),
            Path::new(path).file_stem()?.to_str()?,
        )
    } else if has_extension(path, &["zst", "zstd"]) {
        (
            Some(Compression::Zstd),
            Path::new(path).file_stem()?.to_str()?,
        )
    } else {
        (None, path)
    };
    let format = if has_extension(inner, &["csv"]) {
        TextFormat::Csv(b',')
    } else if has_extension(inner, &["tsv", "tab"]) {
        TextFormat::Csv(b'\t')
    } else if has_extension(inner, &["jsonl", "ndjson"]) {
        TextFormat::JsonLines
    } else if has_extension(inner, &["json"]) {
        TextFormat::JsonArray
    } else if compression.is_none() && has_extension(inner, &["xlsx", "xlsm", "xlsb", "xls", "ods"])
    {
        TextFormat::Excel
    } else {
        return None;
    };
    Some((format, compression))
}

/// The format of an uncompressed text file (CSV, TSV, JSON lines), as step 1 read them.
pub fn text_format(path: &str) -> Option<TextFormat> {
    match source_format(path)? {
        (format @ (TextFormat::Csv(_) | TextFormat::JsonLines), None) => Some(format),
        _ => None,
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
        TextFormat::JsonLines | TextFormat::JsonArray | TextFormat::Excel => {
            LazyJsonLineReader::new(path)
                .with_infer_schema_length(std::num::NonZeroUsize::new(INFER_ROWS))
                .finish()
        }
    }
}

fn parquet_options() -> ParquetWriteOptions {
    ParquetWriteOptions {
        compression: ParquetCompression::Zstd(None),
        row_group_size: Some(ROW_GROUP_ROWS),
        ..Default::default()
    }
}

fn write(frame: LazyFrame, target: &str) -> PolarsResult<()> {
    frame
        .sink(
            SinkDestination::File {
                target: SinkTarget::Path(PlRefPath::from(target)),
            },
            FileWriteFormat::Parquet(Arc::new(parquet_options())),
            UnifiedSinkArgs::default(),
        )?
        .collect_with_engine(Engine::Streaming)?;
    Ok(())
}

/// Converts `source` to a Parquet file at `target`, written to `target.partial` first and
/// renamed, so a half-written file is never read. The answer: `{"as_text": null}` or
/// `{"as_text": "<why every column was read as text>"}`; a workbook's adds `"sheet"` and
/// `"sheets"`.
pub fn convert_text_table(source: &str, target: &str) -> Result<Value, AtlasError> {
    let Some((format, compression)) = source_format(source) else {
        return Err(AtlasError::invalid(
            "Only CSV, TSV, JSON, JSON lines and Excel files are converted",
        ));
    };
    if !Path::new(source).is_file() {
        return Err(AtlasError::invalid("The file does not exist"));
    }
    // The conversion's files in a folder of its own, removed whole at the end: Polars'
    // streaming sink created the partial file after a failed attempt had removed it, and it
    // stayed beside the cache (I-1036, Linux CI). A file written after the folder is gone
    // cannot be created.
    let work = format!(
        "{target}.work-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos())
    );
    std::fs::create_dir_all(&work)
        .map_err(|error| AtlasError::engine(format!("The conversion's folder: {error}")))?;
    let temporary = [
        format!("{work}/plain"),
        format!("{work}/lines.jsonl"),
        format!("{work}/converted.parquet"),
    ];
    let result = guarded(source, || {
        convert_unguarded(source, target, (format, compression), &temporary)
    });
    let _ = std::fs::remove_dir_all(&work);
    result.map_err(|e| e.without_path(target).without_path(&work))
}

fn convert_unguarded(
    source: &str,
    target: &str,
    (mut format, compression): (TextFormat, Option<Compression>),
    temporary: &[String; 3],
) -> Result<Value, AtlasError> {
    let partial = &temporary[2];
    if format == TextFormat::Excel {
        let (frame, sheet, sheets) = crate::excel::first_sheet(source)?;
        write_frame(frame, partial)?;
        keep(partial, target)?;
        return Ok(json!({ "as_text": null, "sheet": sheet, "sheets": sheets }));
    }
    let mut text = source.to_string();
    if let Some(compression) = compression {
        decompress(source, compression, &temporary[0])?;
        text.clone_from(&temporary[0]);
    }
    if format == TextFormat::JsonArray {
        json_array_to_lines(&text, &temporary[1])?;
        text.clone_from(&temporary[1]);
        format = TextFormat::JsonLines;
    }
    let attempt = |all_text: bool| -> Result<(), AtlasError> {
        let _ = std::fs::remove_file(partial);
        let result = scan(&text, format, all_text).and_then(|frame| write(frame, partial));
        result.map_err(|error| {
            AtlasError::from(error)
                .without_path(&text)
                .without_path(source)
        })
    };
    let mut as_text = None;
    if let Err(error) = attempt(false) {
        let retry = matches!(format, TextFormat::Csv(_)) && attempt(true).is_ok();
        if !retry {
            let _ = std::fs::remove_file(partial);
            return Err(AtlasError::invalid(describe(error.message())));
        }
        as_text = Some(describe(error.message()));
    }
    keep(partial, target)?;
    Ok(json!({ "as_text": as_text }))
}

fn keep(partial: &str, target: &str) -> Result<(), AtlasError> {
    std::fs::rename(partial, target)
        .map_err(|error| AtlasError::engine(format!("The converted file was not kept: {error}")))
}

fn write_frame(mut frame: DataFrame, target: &str) -> Result<(), AtlasError> {
    let options = parquet_options();
    let file = File::create(target)
        .map_err(|error| AtlasError::engine(format!("The converted file: {error}")))?;
    ParquetWriter::new(file)
        .with_compression(options.compression)
        .with_row_group_size(options.row_group_size)
        .finish(&mut frame)
        .map_err(AtlasError::from)?;
    Ok(())
}

/// Decompresses `source` to `target`, a buffer at a time.
fn decompress(source: &str, compression: Compression, target: &str) -> Result<(), AtlasError> {
    let input = BufReader::new(
        File::open(source).map_err(|error| AtlasError::invalid(format!("{error}")))?,
    );
    let mut reader: Box<dyn Read> = match compression {
        Compression::Gzip => Box::new(flate2::read::MultiGzDecoder::new(input)),
        Compression::Zstd => Box::new(
            zstd::stream::read::Decoder::new(input)
                .map_err(|error| AtlasError::invalid(format!("Not zstd: {error}")))?,
        ),
    };
    let limit = std::env::var(MAX_PLAIN_VARIABLE)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(DEFAULT_MAX_PLAIN_BYTES);
    let mut output = BufWriter::new(
        File::create(target).map_err(|error| AtlasError::engine(format!("{error}")))?,
    );
    let written =
        std::io::copy(&mut reader.by_ref().take(limit), &mut output).map_err(|error| {
            AtlasError::invalid(format!(
                "The file could not be decompressed ({}): {error}",
                match compression {
                    Compression::Gzip => "gzip",
                    Compression::Zstd => "zstd",
                }
            ))
        })?;
    if written == limit && reader.read(&mut [0u8; 1]).is_ok_and(|more| more > 0) {
        return Err(AtlasError::invalid(format!(
            "The file decompresses to more than {} MB, past the limit of the conversion \
             cache; raise MAGE_COLUMN_ATLAS_FILE_CACHE_MB to open it",
            limit / (1024 * 1024)
        )));
    }
    output
        .flush()
        .map_err(|error| AtlasError::engine(format!("{error}")))
}

/// Writes the elements of the JSON array in `source` to `target` as JSON lines, one element
/// in memory at a time. Anything but an array of objects is refused, saying what it is.
fn json_array_to_lines(source: &str, target: &str) -> Result<(), AtlasError> {
    use serde::de::{Deserializer as _, SeqAccess, Visitor};

    struct Lines<'w> {
        out: &'w mut BufWriter<File>,
    }

    impl<'de> Visitor<'de> for Lines<'_> {
        type Value = usize;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("a JSON array of objects")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<usize, A::Error> {
            use serde::de::Error as _;
            let mut count = 0;
            while let Some(item) = items.next_element::<Value>()? {
                if !item.is_object() {
                    return Err(A::Error::custom(format!(
                        "element {} is not an object: each element is a row",
                        count + 1
                    )));
                }
                serde_json::to_writer(&mut *self.out, &item).map_err(A::Error::custom)?;
                self.out.write_all(b"\n").map_err(A::Error::custom)?;
                count += 1;
            }
            Ok(count)
        }
    }

    let input = BufReader::new(
        File::open(source).map_err(|error| AtlasError::invalid(format!("{error}")))?,
    );
    let mut out = BufWriter::new(
        File::create(target).map_err(|error| AtlasError::engine(format!("{error}")))?,
    );
    let mut reader = serde_json::Deserializer::from_reader(input);
    reader
        .deserialize_seq(Lines { out: &mut out })
        .map_err(|error| AtlasError::invalid(format!("Not a JSON array of rows: {error}")))?;
    // Only whitespace may follow the array.
    reader
        .end()
        .map_err(|_| AtlasError::invalid("Not a JSON array of rows: text after the array"))?;
    out.flush()
        .map_err(|error| AtlasError::engine(format!("{error}")))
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
        assert_eq!(
            source_format("x.csv.gz"),
            Some((TextFormat::Csv(b','), Some(Compression::Gzip)))
        );
        assert_eq!(
            source_format("x.TSV.ZST"),
            Some((TextFormat::Csv(b'\t'), Some(Compression::Zstd)))
        );
        assert_eq!(source_format("x.json"), Some((TextFormat::JsonArray, None)));
        assert_eq!(source_format("x.xlsx"), Some((TextFormat::Excel, None)));
        assert_eq!(source_format("x.xlsx.gz"), None);
        assert_eq!(source_format("x.parquet.gz"), None);
        assert_eq!(source_format("x.gz"), None);
    }

    #[test]
    fn describe_keeps_the_first_line() {
        assert_eq!(describe("bad value\n\nHint: try this"), "bad value");
        assert_eq!(describe(""), "The file could not be read");
    }
}
