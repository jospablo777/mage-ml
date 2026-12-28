//! Failing without another attempt.

use std::fmt;

/// An error that ends the block's attempts, whatever its `retry_config` says: for what
/// another attempt would meet again, such as a file that does not exist yet.
///
/// ```no_run
/// use mage::prelude::*;
///
/// fn check(status: u16, year: i32) -> Result<()> {
///     if status == 404 {
///         return Err(stop_retrying(format!("The file of {year} is not published yet")));
///     }
///     ensure!(status == 200, "The server answered {status}"); // tried again
///     Ok(())
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StopRetrying(String);

impl StopRetrying {
    pub fn new(message: impl Into<String>) -> StopRetrying {
        StopRetrying(message.into())
    }
}

impl fmt::Display for StopRetrying {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for StopRetrying {}

/// A [`StopRetrying`] as the error a block returns.
pub fn stop_retrying(message: impl Into<String>) -> anyhow::Error {
    StopRetrying::new(message).into()
}

/// Whether the error, or one it was made from, is a [`StopRetrying`]: `.context("...")` on
/// it keeps what it says.
pub(crate) fn stops(error: &anyhow::Error) -> bool {
    error
        .chain()
        .any(<dyn std::error::Error>::is::<StopRetrying>)
}

#[cfg(test)]
mod tests {
    use anyhow::{Context as _, anyhow};

    use super::{stop_retrying, stops};
    use crate::protocol::ErrorRecord;

    #[test]
    fn a_stop_is_found_under_its_context_and_other_errors_are_retried() {
        let stop = stop_retrying("No file of 2031");
        assert_eq!(stop.to_string(), "No file of 2031");
        assert!(stops(&stop));
        let wrapped = Err::<(), _>(stop)
            .context("Loading the census")
            .unwrap_err();
        assert!(stops(&wrapped));
        assert!(!ErrorRecord::returned(&wrapped, None).retryable);
        assert!(ErrorRecord::returned(&anyhow!("The server is busy"), None).retryable);
    }
}
