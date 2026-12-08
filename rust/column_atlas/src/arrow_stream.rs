//! Frames handed to Python through the Arrow C stream interface: Polars and pyarrow take the
//! columns without copying them. Before, a frame was written as an Arrow IPC stream, copied
//! into Python bytes and read again, which held about twice the frame's size more at the
//! peak of a load.

use polars::prelude::*;
use polars_arrow::array::{Array, StructArray};
use polars_arrow::datatypes::{ArrowDataType, Field as ArrowFieldOf};
use polars_arrow::ffi::{export_iterator, ArrowArrayStream};

/// The frame as an Arrow C stream of its chunks, each a struct array of its columns, in
/// the Arrow types an IPC stream of the frame has (Polars' newest: string and binary
/// views).
pub fn frame_stream(mut frame: DataFrame) -> ArrowArrayStream {
    // Columns of other chunkings are aligned (a copy only when they differ).
    frame.align_chunks();
    let level = CompatLevel::newest();
    let fields: Vec<ArrowFieldOf> = frame
        .schema()
        .to_arrow(level)
        .iter_values()
        .cloned()
        .collect();
    let dtype = ArrowDataType::Struct(fields);
    let height = frame.height();
    let mut chunks: Vec<Box<dyn Array>> = frame
        .iter_chunks(level, false)
        .map(|batch| {
            let length = batch.height();
            StructArray::new(dtype.clone(), length, batch.into_arrays(), None).boxed()
        })
        .collect();
    if chunks.is_empty() || height == 0 {
        // A frame with no rows (or no columns) still says its columns.
        chunks = vec![StructArray::new_empty(dtype.clone()).boxed()];
    }
    let field = ArrowFieldOf::new(PlSmallStr::EMPTY, dtype, false);
    export_iterator(Box::new(chunks.into_iter().map(Ok)), field)
}

#[cfg(test)]
mod tests {
    use super::*;
    use polars_arrow::ffi::ArrowArrayStreamReader;

    #[allow(
        unsafe_code,
        reason = "reads the C stream back as a consumer (pyarrow) does"
    )]
    fn read_back(mut stream: ArrowArrayStream) -> (usize, Vec<String>) {
        let mut reader = unsafe { ArrowArrayStreamReader::try_new(&mut stream) }.unwrap();
        let names = match reader.field().dtype() {
            ArrowDataType::Struct(fields) => fields.iter().map(|f| f.name.to_string()).collect(),
            other => panic!("a struct, not {other:?}"),
        };
        let mut rows = 0;
        while let Some(chunk) = unsafe { reader.next() } {
            rows += chunk.unwrap().len();
        }
        (rows, names)
    }

    #[test]
    fn frames_stream_their_rows_and_columns() {
        let frame = df!("a" => [1i64, 2, 3], "b" => ["x", "y", "z"]).unwrap();
        let mut two = frame.clone();
        two.vstack_mut(&frame).unwrap();
        assert_eq!(
            read_back(frame_stream(two)),
            (6, vec!["a".into(), "b".into()])
        );
        let empty = frame.head(Some(0));
        assert_eq!(
            read_back(frame_stream(empty)),
            (0, vec!["a".into(), "b".into()])
        );
    }
}
