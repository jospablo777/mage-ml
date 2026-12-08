//! Singer as MageML's Python Singer programs speak it (ADR-0050): the messages, catalogs,
//! state and stream schemas they read and write, and the values and names their
//! destinations produce, so the Rust connectors behind `mage-service singer` are drop-in
//! replacements. No I/O: connector crates do the reading and writing.
//!
//! Python's behavior is the specification: `tests/golden` holds what the Python functions
//! give (scripts/singer/golden.py), and the tests here compare against it.

pub mod aws_names;
pub mod batch;
pub mod clickhouse;
pub mod coerce;
pub mod datelike;
pub mod destination;
pub mod discovery;
pub mod formats;
pub mod iso;
pub mod mysql;
pub mod mysqltext;
pub mod names;
pub mod pandas;
pub mod pgtext;
pub mod polars_csv;
pub mod postgres;
pub mod pyvalue;
pub mod records;
pub mod schema;
pub mod sdk;
pub mod source;
pub mod validate;

pub use pyvalue::PyValue;

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum SingerError {
    #[error("not JSON: {0}")]
    Json(String),
    #[error("{0}")]
    Invalid(String),
    /// A failure that may pass on its own (a dropped connection, a server restarting, a
    /// deadlock): the work is tried again after a pause.
    #[error("{0}")]
    Retryable(String),
}

impl SingerError {
    pub fn is_retryable(&self) -> bool {
        matches!(self, SingerError::Retryable(_))
    }
}

/// How often and how patiently retryable failures are tried again: `retries` attempts after
/// the first, waiting `first_wait` and doubling up to `max_wait`. `MAGE_SINGER_RETRIES` and
/// `MAGE_SINGER_RETRY_SECONDS` override the defaults (5 retries, from 1 s).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RetryPolicy {
    pub retries: u32,
    pub first_wait: std::time::Duration,
    pub max_wait: std::time::Duration,
}

impl RetryPolicy {
    pub fn from_env() -> RetryPolicy {
        let retries = std::env::var("MAGE_SINGER_RETRIES")
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(5);
        let first = std::env::var("MAGE_SINGER_RETRY_SECONDS")
            .ok()
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|s| *s >= 0.0)
            .unwrap_or(1.0);
        RetryPolicy {
            retries,
            first_wait: std::time::Duration::from_secs_f64(first),
            max_wait: std::time::Duration::from_secs(30),
        }
    }

    /// The pause before retry `attempt` (1 for the first retry).
    pub fn wait(&self, attempt: u32) -> std::time::Duration {
        let factor = 2u32.saturating_pow(attempt.saturating_sub(1).min(16));
        self.first_wait.saturating_mul(factor).min(self.max_wait)
    }
}
