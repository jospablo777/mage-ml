//! A block failure and the inputs blocks read, as Python and Rust take them.

use mage_service_core::manifest::Retry;

use super::{RunLog, Value, json};

pub(crate) struct BlockFailure {
    pub(crate) message: String,
    pub(crate) details: String,
    pub(crate) retryable: bool,
    /// What `never_retry` is matched with; boxed, so a failure stays small in a `Result`.
    pub(crate) error: Box<ErrorFacts>,
}

/// The error a block raised, as its worker described it.
#[derive(Default)]
pub(crate) struct ErrorFacts {
    /// The names `never_retry` can use for it.
    types: Vec<String>,
    /// Its message, when the failure's has more than that (the calls of an R block).
    message: Option<String>,
}

impl BlockFailure {
    pub(crate) fn fatal(message: impl Into<String>) -> BlockFailure {
        BlockFailure {
            message: message.into(),
            retryable: false,
            ..BlockFailure::retryable("")
        }
    }

    pub(crate) fn retryable(message: impl Into<String>) -> BlockFailure {
        BlockFailure {
            message: message.into(),
            details: String::new(),
            retryable: true,
            error: Box::default(),
        }
    }

    /// The failure in a Python worker's answer (`BlockError.answer` in worker.py).
    pub(crate) fn from_worker(error: &Value) -> BlockFailure {
        let text = |key: &str| error.get(key).and_then(Value::as_str).map(str::to_string);
        BlockFailure {
            message: text("message").unwrap_or_else(|| "the block failed".into()),
            details: text("details").unwrap_or_default(),
            // Code that does not load fails the same way on every attempt.
            retryable: error.get("phase").and_then(Value::as_str) != Some("load")
                && error.get("retryable").and_then(Value::as_bool) != Some(false),
            error: Box::new(ErrorFacts {
                types: error
                    .get("types")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(|name| name.as_str().map(str::to_string))
                    .collect(),
                message: text("error_message"),
            }),
        }
    }

    /// Whether another attempt could end differently; logs which entry of the block's
    /// `never_retry` says it could not.
    pub(crate) fn may_retry(&self, retry: &Retry, log: &RunLog, block: &str) -> bool {
        if !self.retryable {
            return false;
        }
        let message = self.error.message.as_deref().unwrap_or(&self.message);
        let matched = retry.never_retries(&self.error.types, message);
        if let Some(entry) = matched
            && retry.retries > 0
        {
            log.info(
                Some(block),
                &format!("Not tried again: never_retry in its retry_config has \"{entry}\"."),
            );
        }
        matched.is_none()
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
