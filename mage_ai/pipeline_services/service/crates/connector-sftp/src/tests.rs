use mage_singer::PyValue;

use crate::pycsv::{self, Decoded, DictReader, Reader};
use crate::singer_source::each_part;

fn s(text: &str) -> PyValue {
    PyValue::Str(text.into())
}

/// `bytes` decoded as a file of them is, or the decoding error.
fn decode(bytes: &[u8], encoding: &str) -> Result<String, String> {
    let mut chars = Decoded::new(bytes, encoding)?;
    let text: String = chars.by_ref().collect();
    match chars.error().get() {
        Some(e) => Err(e.clone()),
        None => Ok(text),
    }
}

/// The parts of a file of `bytes` named `name`.
fn decompress(name: &str, bytes: Vec<u8>) -> Result<Vec<Vec<u8>>, mage_singer::SingerError> {
    use std::io::Write;
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&bytes).unwrap();
    let mut parts = Vec::new();
    each_part(name, file, &mut |part| {
        let mut bytes = Vec::new();
        part.read_to_end(&mut bytes).unwrap();
        parts.push(bytes);
        Ok(true)
    })?;
    Ok(parts)
}

fn rows(text: &str, delimiter: char) -> Vec<Vec<String>> {
    let mut reader = Reader::new(Decoded::new(text.as_bytes(), "utf-8").unwrap(), delimiter);
    let mut out = Vec::new();
    while let Some(row) = reader.next_row() {
        out.push(row);
    }
    out
}

#[test]
fn rows_split_as_pythons_csv_module_splits_them() {
    assert_eq!(
        rows("a,b\n\"x,y\",\"l1\r\nl2\"\n\"q\"\"q\"z,\n", ','),
        vec![
            vec!["a".to_string(), "b".into()],
            vec!["x,y".into(), "l1\nl2".into()],
            vec!["q\"qz".into(), String::new()],
        ]
    );
    // An empty line is an empty row; a quote inside a field is text.
    assert_eq!(
        rows("a|b\r\n\r\nx\"y|1", '|'),
        vec![
            vec!["a".to_string(), "b".into()],
            vec![],
            vec!["x\"y".into(), "1".into()],
        ]
    );
}

#[test]
fn dict_rows_fill_and_keep_as_dict_reader_did() {
    let text = "a,b,a\n1,2,3\n\n4\n5,6,7,8,9\n";
    let mut reader = DictReader::new(text.chars(), ',');
    assert_eq!(reader.fieldnames, ["a", "b", "a"]);
    // A repeated name: its first place, its last value.
    assert_eq!(
        reader.next_row().unwrap(),
        vec![("a".to_string(), s("3")), ("b".into(), s("2"))]
    );
    assert_eq!(
        reader.next_row().unwrap(),
        vec![
            ("a".to_string(), PyValue::Null),
            ("b".into(), PyValue::Null)
        ]
    );
    assert_eq!(
        reader.next_row().unwrap(),
        vec![
            ("a".to_string(), s("7")),
            ("b".into(), s("6")),
            (pycsv::EXTRA.into(), PyValue::List(vec![s("8"), s("9")])),
        ]
    );
    assert!(reader.next_row().is_none());
}

#[test]
fn headers_are_sanitized_as_tap_sftp_did() {
    assert_eq!(pycsv::sanitize("1st Name"), "x_1st_name");
    assert_eq!(pycsv::sanitize("Total $"), "total_");
    assert_eq!(pycsv::sanitize("Ünïcode Key"), "_n_code_key");
}

#[test]
fn text_is_decoded_with_pythons_codec_names() {
    assert_eq!(decode("café".as_bytes(), "utf-8").unwrap(), "café");
    assert_eq!(decode(b"caf\xe9", "latin-1").unwrap(), "café");
    assert_eq!(decode(b"caf\xe9", "latin_1").unwrap(), "café");
    // utf-8 keeps a byte order mark as text, utf-8-sig drops it.
    assert_eq!(decode(b"\xef\xbb\xbfa", "utf-8").unwrap(), "\u{feff}a");
    assert_eq!(decode(b"\xef\xbb\xbfa", "utf-8-sig").unwrap(), "a");
    assert!(decode(b"caf\xe9", "utf-8").is_err());
    // Read a chunk at a time: characters and \r\n cut by a chunk's end stay whole.
    let long = format!("{}é\r\nb\rc", "x".repeat((1 << 16) - 1));
    assert_eq!(
        decode(long.as_bytes(), "utf-8").unwrap(),
        format!("{}é\nb\nc", "x".repeat((1 << 16) - 1))
    );
    let long = format!("{}\r\nb", "x".repeat((1 << 16) - 1));
    assert_eq!(
        decode(long.as_bytes(), "utf-8").unwrap(),
        format!("{}\nb", "x".repeat((1 << 16) - 1))
    );
    // Text cut short ends in an error, not in a character it never had.
    assert!(decode(b"caf\xc3", "utf-8").is_err());
    assert!(
        decode(b"x", "klingon")
            .unwrap_err()
            .contains("unknown encoding")
    );
}

#[test]
fn compressed_files_are_read_as_their_parts() {
    use std::io::Write;
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(b"n\n1\n").unwrap();
    assert_eq!(
        decompress("a.csv.gz", gz.finish().unwrap()).unwrap(),
        vec![b"n\n1\n".to_vec()]
    );
    let mut archive = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    let options = zip::write::SimpleFileOptions::default();
    archive.add_directory("folder/", options).unwrap();
    archive.start_file("one.csv", options).unwrap();
    archive.write_all(b"n\n1\n").unwrap();
    archive.start_file("two.csv", options).unwrap();
    archive.write_all(b"n\n2\n").unwrap();
    let bytes = archive.finish().unwrap().into_inner();
    assert_eq!(
        decompress("a.zip", bytes).unwrap(),
        vec![b"n\n1\n".to_vec(), b"n\n2\n".to_vec()]
    );
    assert!(
        decompress("a.tar.gz", Vec::new())
            .unwrap_err()
            .to_string()
            .contains("tar.gz")
    );
    assert_eq!(
        decompress("a.csv", b"x".to_vec()).unwrap(),
        vec![b"x".to_vec()]
    );
}
