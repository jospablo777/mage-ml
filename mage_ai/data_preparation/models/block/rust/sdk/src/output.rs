//! Block function return values. Tables become Mage `DataFrame` outputs, JSON values
//! become dict or list outputs, a bool is a conditional block's decision and `()` is no
//! output. A `Result` fails the block with its error.

use std::path::Path;

use crate::prelude::*;
use serde_json::Value;

use crate::protocol::{FrameFormat, OutputRecord};

pub enum Output {
    Lazy(Box<LazyFrame>),
    Frame(DataFrame),
    Json(Value),
    Decision(bool),
}

#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be returned by a Mage block function",
    label = "Mage cannot store this",
    note = "a block function returns LazyFrame, DataFrame, serde_json::Value, bool (conditional blocks) or (), a tuple or Vec of tables, an Option of these, or a Result of any of them"
)]
pub trait IntoOutputs {
    fn into_outputs(self) -> anyhow::Result<Vec<Output>>;
}

impl IntoOutputs for () {
    fn into_outputs(self) -> anyhow::Result<Vec<Output>> {
        Ok(Vec::new())
    }
}

impl IntoOutputs for LazyFrame {
    fn into_outputs(self) -> anyhow::Result<Vec<Output>> {
        Ok(vec![Output::Lazy(Box::new(self))])
    }
}

impl IntoOutputs for DataFrame {
    fn into_outputs(self) -> anyhow::Result<Vec<Output>> {
        Ok(vec![Output::Frame(self)])
    }
}

impl IntoOutputs for Value {
    fn into_outputs(self) -> anyhow::Result<Vec<Output>> {
        Ok(vec![Output::Json(self)])
    }
}

impl IntoOutputs for bool {
    fn into_outputs(self) -> anyhow::Result<Vec<Output>> {
        Ok(vec![Output::Decision(self)])
    }
}

impl<T: IntoOutputs> IntoOutputs for Option<T> {
    fn into_outputs(self) -> anyhow::Result<Vec<Output>> {
        match self {
            Some(value) => value.into_outputs(),
            None => Ok(Vec::new()),
        }
    }
}

impl<T: IntoOutputs, E: Into<anyhow::Error>> IntoOutputs for Result<T, E> {
    fn into_outputs(self) -> anyhow::Result<Vec<Output>> {
        self.map_err(Into::into)?.into_outputs()
    }
}

/// Several outputs: `output_0`, `output_1`, ... in order.
impl IntoOutputs for Vec<DataFrame> {
    fn into_outputs(self) -> anyhow::Result<Vec<Output>> {
        Ok(self.into_iter().map(Output::Frame).collect())
    }
}

impl IntoOutputs for Vec<LazyFrame> {
    fn into_outputs(self) -> anyhow::Result<Vec<Output>> {
        Ok(self
            .into_iter()
            .map(|frame| Output::Lazy(Box::new(frame)))
            .collect())
    }
}

macro_rules! tuple_outputs {
    ($($name:ident),+) => {
        impl<$($name: IntoOutputs),+> IntoOutputs for ($($name,)+) {
            #[allow(non_snake_case)]
            fn into_outputs(self) -> anyhow::Result<Vec<Output>> {
                let ($($name,)+) = self;
                let mut outputs = Vec::new();
                $(outputs.extend($name.into_outputs()?);)+
                Ok(outputs)
            }
        }
    };
}

tuple_outputs!(A, B);
tuple_outputs!(A, B, C);
tuple_outputs!(A, B, C, D);

fn ipc_options() -> IpcWriterOptions {
    // Uncompressed: Mage reads the file once, right after the block exits.
    IpcWriterOptions {
        compression: None,
        ..Default::default()
    }
}

/// The streaming engine writes the table as it computes it, in order, without holding all of
/// it in memory when the query allows.
fn sink(frame: LazyFrame, path: &Path, format: FrameFormat) -> anyhow::Result<()> {
    let options = match format {
        FrameFormat::Ipc => FileWriteFormat::Ipc(ipc_options()),
        FrameFormat::Parquet => FileWriteFormat::Parquet(Arc::new(ParquetWriteOptions::default())),
    };
    frame
        .sink(
            SinkDestination::File {
                target: SinkTarget::Path(PlRefPath::try_from_path(path)?),
            },
            options,
            UnifiedSinkArgs::default(),
        )?
        .collect_with_engine(Engine::Streaming)?;
    Ok(())
}

/// Writes one output to `dir/output_<index>.<extension>` and describes it.
pub(crate) fn write_output(
    dir: &Path,
    job_dir: &Path,
    index: usize,
    output: Output,
    format: FrameFormat,
) -> anyhow::Result<OutputRecord> {
    let relative = |name: &str| -> anyhow::Result<String> {
        let path = dir.join(name);
        Ok(path
            .strip_prefix(job_dir)
            .unwrap_or(&path)
            .to_string_lossy()
            .into_owned())
    };
    let table = match format {
        FrameFormat::Ipc => format!("output_{index}.arrow"),
        FrameFormat::Parquet => format!("output_{index}.parquet"),
    };
    match output {
        Output::Lazy(frame) => {
            sink(*frame, &dir.join(&table), format)
                .with_context(|| format!("Computing output {index}"))?;
            Ok(OutputRecord::Frame {
                format,
                path: relative(&table)?,
                rows: None,
            })
        }
        Output::Frame(mut frame) => {
            let path = dir.join(&table);
            let rows = frame.height() as u64;
            match format {
                FrameFormat::Ipc => IpcWriter::new(std::fs::File::create(path)?)
                    .with_compression(ipc_options().compression)
                    .finish(&mut frame)
                    .map_err(anyhow::Error::from),
                // The engine encodes on every core: 5 million rows took 0.17 s with
                // ParquetWriter and take 0.024 s.
                FrameFormat::Parquet => sink(frame.lazy(), &path, format),
            }
            .with_context(|| format!("Writing output {index}"))?;
            Ok(OutputRecord::Frame {
                format,
                path: relative(&table)?,
                rows: Some(rows),
            })
        }
        Output::Json(value) => {
            let name = format!("output_{index}.json");
            std::fs::write(dir.join(&name), serde_json::to_vec(&value)?)?;
            Ok(OutputRecord::Json {
                path: relative(&name)?,
            })
        }
        Output::Decision(value) => Ok(OutputRecord::Decision { value }),
    }
}

/// A written table as a plan that reads its file, for the block's tests.
pub(crate) fn scan_frame(path: &Path, format: FrameFormat) -> anyhow::Result<LazyFrame> {
    let path = PlRefPath::try_from_path(path)?;
    Ok(match format {
        FrameFormat::Ipc => {
            LazyFrame::scan_ipc(path, IpcScanOptions::default(), UnifiedScanArgs::default())?
        }
        FrameFormat::Parquet => LazyFrame::scan_parquet(path, ScanArgsParquet::default())?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(frame: &DataFrame) -> (DataFrame, Option<u64>) {
        let dir = tempfile::tempdir().unwrap();
        let record = write_output(
            dir.path(),
            dir.path(),
            0,
            Output::Frame(frame.clone()),
            FrameFormat::Parquet,
        )
        .unwrap();
        let OutputRecord::Frame { path, rows, .. } = record else {
            panic!("a table was written");
        };
        let read = scan_frame(&dir.path().join(path), FrameFormat::Parquet)
            .and_then(|plan| Ok(plan.collect()?))
            .unwrap();
        (read, rows)
    }

    #[test]
    fn a_table_is_stored_in_its_order_with_its_types() {
        // Several row groups, and not sorted: threads that finish early must not go first.
        let rows = 600_000u64;
        let ids = (0..rows).map(|i| (i * 7919) % rows).collect::<Vec<_>>();
        let names = ids
            .iter()
            .map(|i| format!("n{}", i % 11))
            .collect::<Vec<_>>();
        let frame = df!("id" => ids, "name" => names).unwrap();
        assert_eq!(round_trip(&frame), (frame, Some(rows)));
    }

    #[test]
    fn a_table_without_rows_keeps_its_columns() {
        let frame = df!("id" => Vec::<i64>::new(), "name" => Vec::<String>::new()).unwrap();
        assert_eq!(round_trip(&frame), (frame, Some(0)));
        let (read, rows) = round_trip(&DataFrame::empty());
        assert_eq!((read.shape(), rows), ((0, 0), Some(0)));
    }
}
