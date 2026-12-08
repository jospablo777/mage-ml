//! A block failure and the inputs blocks read, as Python and Rust take them.

use super::{Value, json};

pub(crate) struct BlockFailure {
    pub(crate) message: String,
    pub(crate) details: String,
    pub(crate) retryable: bool,
}

impl BlockFailure {
    pub(crate) fn fatal(message: impl Into<String>) -> BlockFailure {
        BlockFailure {
            message: message.into(),
            details: String::new(),
            retryable: false,
        }
    }

    pub(crate) fn retryable(message: impl Into<String>) -> BlockFailure {
        BlockFailure {
            message: message.into(),
            details: String::new(),
            retryable: true,
        }
    }
}

/// An upstream's outputs as one Python argument: its single output, or a list of them, as
/// Mage passes them.
pub(crate) fn python_input(records: &[Value]) -> Value {
    if records.len() == 1 {
        records[0].clone()
    } else {
        json!({"kind": "list", "items": records})
    }
}

/// An upstream's outputs as one Rust block input.
pub(crate) fn rust_input(records: &[Value]) -> Result<Value, String> {
    match records {
        [] => Ok(json!({"kind": "empty"})),
        [record] => match record.get("kind").and_then(Value::as_str) {
            Some("frame") => Ok(json!({
                "kind": "frame",
                "format": record.get("format").cloned().unwrap_or(json!("ipc")),
                "path": record["path"],
            })),
            Some("json") => Ok(json!({"kind": "json", "path": record["path"]})),
            Some(other) => Err(format!(
                "returned a {other} value, which Rust blocks cannot read; return a table or \
                 JSON values"
            )),
            None => Err("returned an output without a kind".into()),
        },
        _ => Err(format!(
            "returned {} outputs; a Rust block takes one value per upstream block",
            records.len()
        )),
    }
}

/// The log line of a completed block in a chain. The first block's span also holds the
/// chain's start-up (worker start and input reads); the line says so, so it adds up with
/// the run summary.
pub(crate) fn chain_block_message(
    elapsed: f64,
    position: usize,
    span_micros: Option<i64>,
) -> String {
    let span = span_micros.unwrap_or(0) as f64 / 1e6;
    let start_up = span - elapsed;
    if position == 0 && start_up >= 0.01 {
        format!("Completed in {elapsed:.2} s in the chain, after {start_up:.2} s starting it.")
    } else {
        format!("Completed in {elapsed:.2} s in the chain.")
    }
}
