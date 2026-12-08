//! The HTTP server of the service's API (and the LLM gateway's): axum's `serve` gave hyper
//! no timer, so hyper's header read timeout never applied and a client that sent half a
//! header line held its connection with no end. Each connection here has the timer and a
//! header timeout; the bodies have theirs in `api::guard_body`.

use std::future::Future;
use std::time::Duration;

use axum::Router;
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::TcpListener;
use tower_service::Service;

/// How long a client has to send a request's headers (`MAGE_SERVICE_HEADER_READ_SECONDS`,
/// 30).
pub fn header_timeout() -> Duration {
    Duration::from_secs(
        std::env::var("MAGE_SERVICE_HEADER_READ_SECONDS")
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .filter(|v| *v > 0)
            .unwrap_or(30),
    )
}

/// How long the server waits after a failed accept (out of file descriptors) before the
/// next: without a pause the loop spun a core.
const ACCEPT_ERROR_PAUSE: Duration = Duration::from_millis(100);

/// Serves `router` until `shutdown` completes, then lets the open connections finish their
/// requests (graceful shutdown) and returns.
pub async fn serve<F>(
    listener: TcpListener,
    router: Router,
    header_timeout: Duration,
    shutdown: F,
) -> std::io::Result<()>
where
    F: Future<Output = ()> + Send,
{
    let (close, closing) = tokio::sync::watch::channel(false);
    let mut connections = tokio::task::JoinSet::new();
    let mut shutdown = std::pin::pin!(shutdown);
    loop {
        tokio::select! {
            () = &mut shutdown => break,
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
            accepted = listener.accept() => {
                let stream = match accepted {
                    Ok((stream, _)) => stream,
                    Err(error) => {
                        crate::log::warn(&format!("The API's accept: {error}"));
                        tokio::time::sleep(ACCEPT_ERROR_PAUSE).await;
                        continue;
                    }
                };
                let _ = stream.set_nodelay(true);
                let router = router.clone();
                let mut closing = closing.clone();
                connections.spawn(async move {
                    let service = hyper::service::service_fn(
                        move |request: hyper::Request<hyper::body::Incoming>| {
                            let mut router = router.clone();
                            async move { router.call(request.map(axum::body::Body::new)).await }
                        },
                    );
                    let connection = hyper::server::conn::http1::Builder::new()
                        .timer(TokioTimer::new())
                        .header_read_timeout(header_timeout)
                        .serve_connection(TokioIo::new(stream), service)
                        .with_upgrades();
                    let mut connection = std::pin::pin!(connection);
                    // Errors are clients that went away or timed out: nothing to answer.
                    tokio::select! {
                        _ = connection.as_mut() => {}
                        _ = closing.changed() => {
                            connection.as_mut().graceful_shutdown();
                            let _ = connection.await;
                        }
                    }
                });
            }
        }
    }
    let _ = close.send(true);
    while connections.join_next().await.is_some() {}
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn a_client_that_stops_inside_its_headers_is_cut_off() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = Router::new().route("/", axum::routing::get(|| async { "ok" }));
        let server = tokio::spawn(serve(
            listener,
            router,
            Duration::from_secs(1),
            std::future::pending(),
        ));
        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: 127.0.")
            .await
            .unwrap();
        let mut buffer = [0u8; 256];
        let read = tokio::time::timeout(Duration::from_secs(5), client.read(&mut buffer)).await;
        // Closed (0 bytes, or an answer and then the close), not left open.
        assert!(read.is_ok(), "the connection was still open after 5 s");
        // A whole request is still answered.
        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut answer = String::new();
        client.read_to_string(&mut answer).await.unwrap();
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        server.abort();
    }
}
