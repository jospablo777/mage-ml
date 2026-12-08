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

    /// Runs `work`, and again after each retryable failure, up to `retries` times.
    /// `retrying` hears each such failure with the retry's number and the wait before it.
    pub fn run<T>(
        &self,
        mut work: impl FnMut() -> Result<T, SingerError>,
        mut retrying: impl FnMut(&SingerError, u32, std::time::Duration),
    ) -> Result<T, SingerError> {
        let mut attempt = 0;
        loop {
            match work() {
                Err(error) if error.is_retryable() && attempt < self.retries => {
                    attempt += 1;
                    let wait = self.wait(attempt);
                    retrying(&error, attempt, wait);
                    std::thread::sleep(wait);
                }
                result => return result,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{RetryPolicy, SingerError};
    use std::time::Duration;

    fn policy(retries: u32) -> RetryPolicy {
        RetryPolicy {
            retries,
            first_wait: Duration::ZERO,
            max_wait: Duration::ZERO,
        }
    }

    #[test]
    fn a_retryable_failure_is_tried_again_until_the_work_succeeds() {
        let mut calls = 0;
        let mut heard = Vec::new();
        let result = policy(5).run(
            || {
                calls += 1;
                if calls < 3 {
                    Err(SingerError::Retryable("deadlock victim".into()))
                } else {
                    Ok(calls)
                }
            },
            |error, attempt, _| heard.push((attempt, error.to_string())),
        );
        assert_eq!(result.ok(), Some(3));
        assert_eq!(
            heard,
            [(1, "deadlock victim".into()), (2, "deadlock victim".into())]
        );
    }

    #[test]
    fn other_failures_and_the_last_retry_end_the_work() {
        let mut calls = 0;
        let invalid = policy(5).run(
            || -> Result<(), SingerError> {
                calls += 1;
                Err(SingerError::Invalid("no such table".into()))
            },
            |_, _, _| {},
        );
        assert!(matches!(invalid, Err(SingerError::Invalid(_))));
        assert_eq!(calls, 1);

        let mut calls = 0;
        let lost = policy(2).run(
            || -> Result<(), SingerError> {
                calls += 1;
                Err(SingerError::Retryable("lost".into()))
            },
            |_, _, _| {},
        );
        assert!(lost.is_err_and(|e| e.is_retryable()));
        assert_eq!(calls, 3);
    }
}
