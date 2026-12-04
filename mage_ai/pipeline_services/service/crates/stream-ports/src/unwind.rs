//! Calls into connector and block code with their panics caught. A panic in a task the
//! engine spawned ended that task without a word: a sink's writer, a transform lane or a
//! source poll stopped, and the stream waited for them forever (I-781). Through
//! [`unwinding`] a panic is an error that names it, which the caller handles as any other
//! failure of that code.

use std::any::Any;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::task::Poll;

/// The future's output, or the message of the panic it raised. A future that panicked is
/// not polled again. Callers pass `async { port.call().await }`, so that a panic in the
/// call itself, before it returns its future, is caught too.
pub async fn unwinding<F: Future>(future: F) -> Result<F::Output, String> {
    let mut future = std::pin::pin!(future);
    std::future::poll_fn(move |cx| {
        match catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(cx))) {
            Ok(Poll::Ready(value)) => Poll::Ready(Ok(value)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(panic_message(payload.as_ref()))),
        }
    })
    .await
}

/// What a panic said: its message when it has one.
pub fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(text) = payload.downcast_ref::<&str>() {
        (*text).to_string()
    } else if let Some(text) = payload.downcast_ref::<String>() {
        text.clone()
    } else {
        "a panic without a message".to_string()
    }
}

/// A connector call whose panic is a fatal error: a bug does not go away by trying again.
pub async fn connector_call<T>(
    what: &str,
    future: impl Future<Output = Result<T, crate::ConnectorError>>,
) -> Result<T, crate::ConnectorError> {
    unwinding(future).await.unwrap_or_else(|panic| {
        Err(crate::ConnectorError::fatal(format!(
            "{what} stopped on a bug (a panic): {panic}"
        )))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block_on<F: Future>(future: F) -> F::Output {
        // The futures here finish on their first poll.
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut future = std::pin::pin!(future);
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("pending"),
        }
    }

    #[test]
    fn a_panic_is_an_error_with_its_message() {
        assert_eq!(block_on(unwinding(async { 7 })), Ok(7));
        let index = 9;
        let failed = block_on(unwinding(async move {
            let rows: Vec<u8> = Vec::new();
            rows[index]
        }));
        assert!(failed.unwrap_err().contains("index out of bounds"));
        let failed = block_on(connector_call("the sink", async {
            if index > 0 {
                panic!("bad row {index}");
            }
            Ok(())
        }));
        let error = failed.unwrap_err();
        assert!(!error.retryable);
        assert_eq!(
            error.message,
            "the sink stopped on a bug (a panic): bad row 9"
        );
    }
}
