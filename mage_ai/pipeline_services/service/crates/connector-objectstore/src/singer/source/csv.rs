//! CSV as the Python sources read it ([`mage_singer::polars_csv`]), and the text of a file
//! that is not UTF-8.
//!
//! Different on purpose: text that is not UTF-8 is decoded from the encoding it looks like
//! (Polars failed on it).
//!
//! A file is read from disk in bounded chunks: its size never sets the memory used.

use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom, Write};

pub use mage_singer::polars_csv::*;

/// Bytes read at a time.
const CHUNK: usize = 1 << 18;

/// A file's text on disk: UTF-8 from `start` on.
pub struct Text {
    file: File,
    start: u64,
}

impl Text {
    /// A reader of the text from its start.
    pub fn reader(&self) -> Result<BufReader<File>, String> {
        let mut file = self.file.try_clone().map_err(|e| e.to_string())?;
        file.seek(SeekFrom::Start(self.start))
            .map_err(|e| e.to_string())?;
        Ok(BufReader::with_capacity(CHUNK, file))
    }
}

/// A downloaded file's text: UTF-8 without its byte order mark, else decoded from the
/// encoding it looks like into another temporary file.
pub fn text(mut file: File) -> Result<Text, String> {
    let fail = |e: std::io::Error| e.to_string();
    file.seek(SeekFrom::Start(0)).map_err(fail)?;
    let mut mark = [0u8; 3];
    let mut have = 0;
    while have < 3 {
        let read = file.read(&mut mark[have..]).map_err(fail)?;
        if read == 0 {
            break;
        }
        have += read;
    }
    let start = if have == 3 && mark == *b"\xef\xbb\xbf" {
        3
    } else {
        0
    };
    if utf8_from(&mut file, start)? {
        return Ok(Text { file, start });
    }
    let encoding = {
        let mut detector = chardetng::EncodingDetector::new();
        each_chunk(&mut file, start, |chunk| {
            detector.feed(chunk, false);
            Ok(())
        })?;
        detector.feed(&[], true);
        detector.guess(None, true)
    };
    let mut decoder = encoding.new_decoder();
    let mut out = std::io::BufWriter::new(tempfile::tempfile().map_err(fail)?);
    let mut decoded = vec![0u8; CHUNK * 3 + 16];
    let mut decode = |chunk: &[u8], last: bool, out: &mut dyn Write| -> Result<(), String> {
        let mut input = chunk;
        loop {
            let (result, read, written, _) = decoder.decode_to_utf8(input, &mut decoded, last);
            out.write_all(&decoded[..written]).map_err(fail)?;
            input = &input[read..];
            if result == encoding_rs::CoderResult::InputEmpty {
                return Ok(());
            }
        }
    };
    each_chunk(&mut file, start, |chunk| decode(chunk, false, &mut out))?;
    decode(&[], true, &mut out)?;
    let file = out.into_inner().map_err(|e| e.to_string())?;
    Ok(Text { file, start: 0 })
}

/// Calls `each` with the file's bytes from `start`, a chunk at a time.
fn each_chunk(
    file: &mut File,
    start: u64,
    mut each: impl FnMut(&[u8]) -> Result<(), String>,
) -> Result<(), String> {
    file.seek(SeekFrom::Start(start))
        .map_err(|e| e.to_string())?;
    let mut buffer = vec![0u8; CHUNK];
    loop {
        let read = file.read(&mut buffer).map_err(|e| e.to_string())?;
        if read == 0 {
            return Ok(());
        }
        each(&buffer[..read])?;
    }
}

/// Whether the file's bytes from `start` are UTF-8.
fn utf8_from(file: &mut File, start: u64) -> Result<bool, String> {
    file.seek(SeekFrom::Start(start))
        .map_err(|e| e.to_string())?;
    mage_singer::polars_csv::is_utf8(&mut *file)
}

/// `bytes` written to a temporary file, as a download leaves an object.
#[cfg(test)]
pub fn file_of(bytes: &[u8]) -> File {
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(bytes).unwrap();
    file
}

/// The text of `bytes`, read through a temporary file.
#[cfg(test)]
pub fn decoded(bytes: &[u8]) -> String {
    let mut out = String::new();
    text(file_of(bytes))
        .unwrap()
        .reader()
        .unwrap()
        .read_to_string(&mut out)
        .unwrap();
    out
}
