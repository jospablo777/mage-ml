//! The service's background loops (the dispatcher, the scheduler, the pruner, alerts, audit
//! shipping, rollouts) kept running. A panic in one ended its task without a word: the
//! service answered requests while nothing ran on schedule, nothing was pruned or shipped
//! (I-781). A loop that panics is logged and started again after a growing wait; one that
//! returns, or is cancelled at shutdown, stays stopped.

use std::future::Future;
use std::time::Duration;

use crate::log;

/// The wait before the n-th restart: 1 s, doubling, at most 60 s.
pub(crate) fn restart_wait(restarts: u32) -> Duration {
    Duration::from_secs((1u64 << restarts.saturating_sub(1).min(6)).min(60))
}

/// Runs `make()` as a task and starts it again whenever it panics.
pub(crate) fn keep_running<F, Fut>(name: &'static str, make: F) -> tokio::task::JoinHandle<()>
where
    F: Fn() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    tokio::spawn(async move {
        let mut restarts = 0u32;
        loop {
            match tokio::spawn(make()).await {
                Ok(()) => return,
                Err(error) if error.is_panic() => {
                    restarts += 1;
                    let wait = restart_wait(restarts);
                    log::error(&format!(
                        "The {name} stopped on a bug (a panic): {}. It starts again in {} s \
                         (restart {restarts}).",
                        mage_stream_ports::unwind::panic_message(error.into_panic().as_ref()),
                        wait.as_secs()
                    ));
                    tokio::time::sleep(wait).await;
                }
                Err(_) => return,
            }
        }
    })
}

/// Every panic, on any thread, in the service's log with where it happened: the default
/// hook wrote a bare line to stderr, outside the JSON log a collector reads.
pub(crate) fn log_panics() {
    std::panic::set_hook(Box::new(|info| {
        let thread = std::thread::current();
        let place = info
            .location()
            .map(|l| format!(" at {}:{}", l.file(), l.line()))
            .unwrap_or_default();
        let message = mage_stream_ports::unwind::panic_message(info.payload());
        let backtrace = std::backtrace::Backtrace::capture();
        let backtrace = match backtrace.status() {
            std::backtrace::BacktraceStatus::Captured => format!("\n{backtrace}"),
            _ => String::new(),
        };
        log::error(&format!(
            "A panic on thread {}{place}: {message}{backtrace}",
            thread.name().unwrap_or("unnamed")
        ));
    }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn restarts_wait_longer_up_to_a_minute() {
        let waits: Vec<u64> = (1..=8).map(|n| restart_wait(n).as_secs()).collect();
        assert_eq!(waits, [1, 2, 4, 8, 16, 32, 60, 60]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_loop_that_panics_starts_again_and_one_that_returns_stays_stopped() {
        let starts = Arc::new(AtomicUsize::new(0));
        let counted = starts.clone();
        let handle = keep_running("test loop", move || {
            let counted = counted.clone();
            async move {
                if counted.fetch_add(1, Ordering::SeqCst) < 2 {
                    panic!("a bug");
                }
            }
        });
        handle.await.unwrap();
        // Two panics, then a run that returned.
        assert_eq!(starts.load(Ordering::SeqCst), 3);
    }
}
