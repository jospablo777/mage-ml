//! singer-sdk's BATCH messages (its batch mode): a stream's records in files the message
//! names, `{"type": "BATCH", "stream": "s", "encoding": {"format": "jsonl", "compression":
//! "gzip"}, "manifest": ["file:///tmp/s-1.json.gz", ...]}`, each file a record per line.
//!
//! [`with_batches`] puts each BATCH message's records in its place as RECORD lines, so a
//! destination takes them as it takes any record: the files are read a line at a time, in
//! the manifest's order, never whole. Files on this machine (`file://` URIs and paths),
//! JSON lines, gzip or not. Parquet files and object storage URIs (`s3://`, ...) are
//! refused by name: the tap's `batch_config` can write JSON lines to a local folder.

use std::io::{BufRead, BufReader, Read};

use crate::SingerError;

fn invalid(message: impl Into<String>) -> SingerError {
    SingerError::Invalid(message.into())
}

#[derive(serde::Deserialize)]
struct Envelope {
    #[serde(rename = "type")]
    kind: Option<String>,
}

#[derive(serde::Deserialize)]
struct Encoding {
    format: Option<String>,
    compression: Option<String>,
}

#[derive(serde::Deserialize)]
struct Message {
    stream: Option<String>,
    encoding: Option<Encoding>,
    manifest: Option<Vec<String>>,
}

/// A BATCH message's stream, its files, and whether they are gzip.
struct Batch {
    stream: String,
    files: std::vec::IntoIter<String>,
    gzip: bool,
}

/// A BATCH file being read: its URI, and its lines.
type OpenFile = (String, Box<dyn BufRead>);

/// What a BATCH message names, or why it cannot be read.
fn batch(line: &str) -> Result<Batch, SingerError> {
    let message: Message = serde_json::from_str(line)
        .map_err(|e| invalid(format!("A BATCH message MageML cannot read ({e}): {line}")))?;
    let stream = message
        .stream
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("A BATCH message has no stream: {line}")))?;
    let encoding = message
        .encoding
        .ok_or_else(|| invalid(format!("The BATCH message of {stream} has no encoding.")))?;
    let format = encoding.format.unwrap_or_default();
    if format != "jsonl" {
        return Err(invalid(format!(
            "The BATCH message of {stream} has {format:?} files; MageML reads JSON lines \
             (\"jsonl\"): set the tap's batch_config encoding format to jsonl."
        )));
    }
    let gzip = match encoding.compression.as_deref() {
        None | Some("none") => false,
        Some("gzip") => true,
        Some(other) => {
            return Err(invalid(format!(
                "The BATCH message of {stream} has {other} files; MageML reads gzip or \
                 uncompressed ones."
            )));
        }
    };
    let files = message.manifest.unwrap_or_default();
    Ok(Batch {
        stream,
        files: files.into_iter(),
        gzip,
    })
}

/// A local path from a manifest's URI.
fn local_path(uri: &str) -> Result<std::path::PathBuf, SingerError> {
    if let Some(rest) = uri.strip_prefix("file://") {
        // file:///tmp/a (empty host) or file://localhost/tmp/a.
        let path = rest.strip_prefix("localhost").unwrap_or(rest);
        return Ok(percent_decoded(path).into());
    }
    if let Some((scheme, _)) = uri.split_once("://") {
        return Err(invalid(format!(
            "A BATCH file at {uri}: MageML reads batch files on this machine, not {scheme}:// \
             storage. Set the tap's batch_config storage root to a local folder \
             (file:///...)."
        )));
    }
    Ok(uri.into())
}

/// `%20` and the like in a URI's path.
fn percent_decoded(path: &str) -> String {
    let bytes = path.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && let Some(value) = path
                .get(i + 1..i + 3)
                .and_then(|h| u8::from_str_radix(h, 16).ok())
        {
            out.push(value);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn open(uri: &str, gzip: bool) -> Result<Box<dyn BufRead>, SingerError> {
    let path = local_path(uri)?;
    let file = std::fs::File::open(&path)
        .map_err(|e| invalid(format!("Opening the BATCH file {}: {e}", path.display())))?;
    let reader: Box<dyn Read> = if gzip {
        Box::new(flate2::read::MultiGzDecoder::new(file))
    } else {
        Box::new(file)
    };
    Ok(Box::new(BufReader::with_capacity(1 << 20, reader)))
}

/// The lines of `input` with each BATCH message replaced by a RECORD line for each record
/// of its files.
pub fn with_batches<I>(input: I) -> impl Iterator<Item = Result<String, SingerError>>
where
    I: Iterator<Item = Result<String, SingerError>>,
{
    let mut input = input;
    let mut current: Option<(Batch, Option<OpenFile>)> = None;
    std::iter::from_fn(move || {
        loop {
            if let Some((batch, file)) = current.as_mut() {
                if file.is_none() {
                    match batch.files.next() {
                        None => {
                            current = None;
                            continue;
                        }
                        Some(uri) => match open(&uri, batch.gzip) {
                            Ok(reader) => *file = Some((uri, reader)),
                            Err(e) => {
                                current = None;
                                return Some(Err(e));
                            }
                        },
                    }
                }
                let (uri, reader) = file.as_mut().expect("opened");
                let mut line = Vec::new();
                match reader.read_until(b'\n', &mut line) {
                    Ok(0) => {
                        *file = None;
                        continue;
                    }
                    Ok(_) => {}
                    Err(e) => {
                        let error = invalid(format!("Reading the BATCH file {uri}: {e}"));
                        current = None;
                        return Some(Err(error));
                    }
                }
                let text = match std::str::from_utf8(&line) {
                    Ok(text) => text.trim(),
                    Err(_) => {
                        let error = invalid(format!("The BATCH file {uri} is not UTF-8 text."));
                        current = None;
                        return Some(Err(error));
                    }
                };
                if text.is_empty() {
                    continue;
                }
                if !text.starts_with('{') {
                    let error = invalid(format!(
                        "A line of the BATCH file {uri} is not a record: {}",
                        text.chars().take(200).collect::<String>()
                    ));
                    current = None;
                    return Some(Err(error));
                }
                let mut record = String::with_capacity(text.len() + batch.stream.len() + 48);
                record.push_str(r#"{"type": "RECORD", "stream": "#);
                record.push_str(&serde_json::to_string(&batch.stream).unwrap_or_default());
                record.push_str(r#", "record": "#);
                record.push_str(text);
                record.push('}');
                return Some(Ok(record));
            }
            let line = match input.next()? {
                Ok(line) => line,
                Err(e) => return Some(Err(e)),
            };
            // Only a line that could be a BATCH is read twice.
            if line.contains("\"BATCH\"")
                && let Ok(Envelope { kind: Some(kind) }) = serde_json::from_str(&line)
                && kind == "BATCH"
            {
                match batch(&line) {
                    Ok(found) => {
                        current = Some((found, None));
                        continue;
                    }
                    Err(e) => return Some(Err(e)),
                }
            }
            return Some(Ok(line));
        }
    })
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    fn expanded(lines: &[&str]) -> Result<Vec<String>, SingerError> {
        with_batches(lines.iter().map(|l| Ok(l.to_string()))).collect()
    }

    #[test]
    fn a_batch_becomes_its_files_records_in_place() {
        let folder = std::env::temp_dir().join(format!("mage_batch_{}", std::process::id()));
        std::fs::create_dir_all(&folder).unwrap();
        let plain = folder.join("a b.jsonl");
        std::fs::write(&plain, "{\"id\": 1}\r\n\n{\"id\": 2}").unwrap();
        let gzipped = folder.join("c.jsonl.gz");
        // Two gzip members, as a file appended to.
        let mut bytes = Vec::new();
        for text in ["{\"id\": 3}\n", "{\"id\": 4, \"s\": \"\\u00e9\"}\n"] {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            encoder.write_all(text.as_bytes()).unwrap();
            bytes.extend(encoder.finish().unwrap());
        }
        std::fs::write(&gzipped, bytes).unwrap();
        let uri = |path: &std::path::Path| {
            format!("file://{}", path.display().to_string().replace(' ', "%20"))
        };
        let lines = expanded(&[
            r#"{"type": "SCHEMA", "stream": "s"}"#,
            &format!(
                r#"{{"type": "BATCH", "stream": "s", "encoding": {{"format": "jsonl"}}, "manifest": ["{}"]}}"#,
                uri(&plain)
            ),
            &format!(
                r#"{{"type": "BATCH", "stream": "s", "encoding": {{"format": "jsonl", "compression": "gzip"}}, "manifest": ["{}"]}}"#,
                gzipped.display()
            ),
            r#"{"type": "STATE", "value": {"note": "BATCH"}}"#,
        ])
        .unwrap();
        assert_eq!(
            lines,
            [
                r#"{"type": "SCHEMA", "stream": "s"}"#,
                r#"{"type": "RECORD", "stream": "s", "record": {"id": 1}}"#,
                r#"{"type": "RECORD", "stream": "s", "record": {"id": 2}}"#,
                r#"{"type": "RECORD", "stream": "s", "record": {"id": 3}}"#,
                r#"{"type": "RECORD", "stream": "s", "record": {"id": 4, "s": "\u00e9"}}"#,
                r#"{"type": "STATE", "value": {"note": "BATCH"}}"#,
            ]
        );
        std::fs::remove_dir_all(&folder).unwrap();
    }

    #[test]
    fn what_cannot_be_read_is_refused_by_name() {
        let refused = |line: &str| expanded(&[line]).unwrap_err().to_string();
        assert!(
            refused(
                r#"{"type": "BATCH", "stream": "s", "encoding": {"format": "parquet"}, "manifest": []}"#
            )
            .contains("set the tap's batch_config encoding format to jsonl")
        );
        assert!(
            refused(
                r#"{"type": "BATCH", "stream": "s", "encoding": {"format": "jsonl"}, "manifest": ["s3://b/k.jsonl"]}"#
            )
            .contains("not s3:// storage")
        );
        assert!(
            refused(
                r#"{"type": "BATCH", "stream": "s", "encoding": {"format": "jsonl", "compression": "zstd"}, "manifest": []}"#
            )
            .contains("gzip or uncompressed")
        );
        assert!(
            refused(
                r#"{"type": "BATCH", "stream": "s", "encoding": {"format": "jsonl"}, "manifest": ["/no/such/file.jsonl"]}"#
            )
            .contains("Opening the BATCH file /no/such/file.jsonl")
        );
        assert!(refused(r#"{"type": "BATCH", "encoding": {}}"#).contains("has no stream"));
    }
}
