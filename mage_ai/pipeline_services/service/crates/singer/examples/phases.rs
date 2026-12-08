//! Times each phase of the destination on a Singer file: cargo run --release -p mage-singer
//! --example phases -- <file>.
use std::time::Instant;

use mage_singer::PyValue;
use mage_singer::postgres::Postgres;
use mage_singer::records::{array_columns, prepare_owned, write_cell};
use mage_singer::schema::columns;

#[derive(serde::Deserialize)]
struct Envelope {
    #[serde(rename = "type")]
    _kind: Option<String>,
    _stream: Option<String>,
}

fn main() {
    use std::io::Write;

    let path = std::env::args().nth(1).expect("a file");
    let text = std::fs::read_to_string(path).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    let schema_line = lines.iter().find(|l| l.contains("\"SCHEMA\"")).unwrap();
    let schema = PyValue::parse(schema_line).unwrap().take("schema").unwrap();
    let cols = columns(&schema, &Postgres).unwrap();
    let arrays = array_columns(&schema);
    let records: Vec<&str> = lines
        .iter()
        .copied()
        .filter(|l| l.contains("\"RECORD\""))
        .collect();

    let t = Instant::now();
    for line in &records {
        let _: Envelope = serde_json::from_str(line).unwrap();
    }
    println!("envelope scan   {:?}", t.elapsed());

    let t = Instant::now();
    let mut parsed = Vec::with_capacity(records.len());
    for line in &records {
        parsed.push(PyValue::parse(line).unwrap());
    }
    println!("full parse      {:?}", t.elapsed());

    let t = Instant::now();
    let mut prepared = Vec::with_capacity(records.len());
    for row in parsed {
        let record = row.take("record").unwrap();
        prepared.push(prepare_owned(record, &schema, &arrays, false).unwrap());
    }
    println!("take + prepare  {:?}", t.elapsed());

    let mut out = std::io::BufWriter::new(
        std::fs::File::create(std::env::args().nth(2).expect("an output file")).unwrap(),
    );
    let t = Instant::now();
    let mut buffer = Vec::with_capacity(1 << 20);
    for record in &prepared {
        for (i, column) in cols.iter().enumerate() {
            if i > 0 {
                buffer.push(b'\t');
            }
            write_cell(column, record.get(&column.name), &mut buffer).unwrap();
        }
        buffer.push(b'\n');
        if buffer.len() > 4 << 20 {
            out.write_all(&buffer).unwrap();
            buffer.clear();
        }
    }
    out.write_all(&buffer).unwrap();
    println!("encode          {:?}", t.elapsed());
    let t = Instant::now();
    drop(prepared);
    println!("drop            {:?}", t.elapsed());
}
