//! A block result: its outputs, kept outputs, test failures and the records of its output
//! files.

use super::{Block, BlockFailure, Language, Path, Service, Value, json};

/// One block's part of a chain's result.
#[derive(Debug, Clone, Default)]
pub(crate) struct ChainBlockResult {
    pub(crate) seconds: f64,
    /// Its output went to the next block as a plan (Rust chains).
    pub(crate) planned: bool,
    /// Its outputs, when the chain keeps them (`MAGE_SERVICE_KEEP_OUTPUTS`).
    pub(crate) outputs: Vec<Value>,
    /// The tables a SQL block read and wrote, for lineage.
    pub(crate) tables: Option<Value>,
}

/// Whether a chain writes every block's outputs, for debugging; by default only the last
/// block's are written (`MAGE_SERVICE_KEEP_OUTPUTS=on`).
pub(crate) fn keep_outputs() -> bool {
    std::env::var("MAGE_SERVICE_KEEP_OUTPUTS").is_ok_and(|v| v == "on" || v == "1")
}

/// Each block's kept outputs in a chain's result (`blocks[].outputs`), with absolute
/// paths.
pub(crate) fn kept_outputs(result: &Value, output_dir: &Path) -> Vec<Vec<Value>> {
    result
        .get("blocks")
        .and_then(Value::as_array)
        .map(|blocks| {
            blocks
                .iter()
                .map(|b| output_records(&json!({"outputs": b.get("outputs")}), output_dir))
                .collect()
        })
        .unwrap_or_default()
}

/// A block as the Python worker takes it, with the files of its conditions.
pub(crate) fn worker_block(service: &Service, block: &Block, pipeline_uuid: &str) -> Value {
    let conditionals = service
        .manifest
        .pipeline(pipeline_uuid)
        .map(|p| p.conditionals.as_slice())
        .unwrap_or_default();
    let conditions: Vec<Value> = block
        .conditions
        .iter()
        .filter_map(|uuid| conditionals.iter().find(|c| &c.uuid == uuid))
        .map(|c| json!({"uuid": c.uuid, "file": service.project_dir().join(&c.file)}))
        .collect();
    json!({
        "conditions": conditions,
        "uuid": block.uuid,
        "type": block.block_type.as_str(),
        "file": service.project_dir().join(&block.file),
        "configuration": block.configuration,
        "language": match block.language {
            Language::R => "r",
            Language::Sql => "sql",
            _ => "python",
        },
        "pipeline_uuid": pipeline_uuid,
        "sql": block.sql,
        "sha256": block.sha256,
    })
}

/// The marker a chain prints before each block (`mage::runtime::BLOCK_MARKER`).
pub(crate) const BLOCK_MARKER: &str = "\u{1e}mage-block ";

pub(crate) fn read_result(path: &Path) -> Result<Value, BlockFailure> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| BlockFailure::retryable(format!("could not read the result: {e}")))?;
    serde_json::from_str(&text).map_err(|e| BlockFailure::retryable(format!("invalid result: {e}")))
}

pub(crate) fn test_failures(result: &Value) -> Result<(), BlockFailure> {
    let tests = result
        .get("tests")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let failed: Vec<String> = tests
        .iter()
        .filter(|t| t.get("passed").and_then(Value::as_bool) == Some(false))
        .map(|t| {
            format!(
                "{}: {}",
                t.get("name").and_then(Value::as_str).unwrap_or("test"),
                t.get("message").and_then(Value::as_str).unwrap_or("failed")
            )
        })
        .collect();
    if failed.is_empty() {
        return Ok(());
    }
    Err(BlockFailure::retryable(format!(
        "{} of {} tests failed: {}",
        failed.len(),
        tests.len(),
        failed.join("; ")
    )))
}

/// The output records of a result, with paths made absolute.
pub(crate) fn output_records(result: &Value, output_dir: &Path) -> Vec<Value> {
    result
        .get("outputs")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|mut record| {
            if let Some(path) = record.get("path").and_then(Value::as_str) {
                record["path"] = json!(output_dir.join(path));
            }
            record
        })
        .collect()
}

/// Why a Rust binary failed, and the block that failed when it ran a chain.
pub(crate) fn rust_failure(
    job_dir: &Path,
    status: std::process::ExitStatus,
) -> (BlockFailure, Option<String>) {
    let error = std::fs::read_to_string(job_dir.join("error.json"))
        .ok()
        .and_then(|text| serde_json::from_str::<Value>(&text).ok());
    let block = error
        .as_ref()
        .and_then(|e| e.get("block_uuid"))
        .and_then(Value::as_str)
        .map(str::to_string);
    // The block returned a `StopRetrying` (the SDK's retries module).
    let retryable = error
        .as_ref()
        .and_then(|e| e.get("retryable"))
        .and_then(Value::as_bool)
        != Some(false);
    let message = error.map_or_else(
        || format!("the block exited{}", crate::python::describe_exit(status)),
        |error| {
            let message = error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            match error.get("location").and_then(Value::as_str) {
                Some(location) => format!("{message} (at {location})"),
                None => message,
            }
        },
    );
    let failure = BlockFailure {
        retryable,
        ..BlockFailure::retryable(message)
    };
    (failure, block)
}
