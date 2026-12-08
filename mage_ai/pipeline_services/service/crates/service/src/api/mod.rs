//! The HTTP API.
//!
//! Reads need the read token or the full token; starting runs, cancelling and control
//! commands need the full token. `/healthz` and `/metrics` need none: they hold counts and
//! durations, never data, variables or errors.
//!
//! A handler answers every failure with a status and a message; it never panics (the
//! error-message rule in QUALITY.md, enforced by clippy in CI).
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::todo,
    clippy::unimplemented
)]

use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::extract::{DefaultBodyLimit, Extension, MatchedPath, Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use mage_service_core::protocol::{
    ControlCommand, ControlReceipt, ControlRequest, RunDetail, RunRequest, RunStatus,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::service::{AdmissionError, BUCKETS, Service};
use crate::traces::{Kind, Span, SpanContext};

mod control;
mod metrics;
mod models;
mod outputs;
mod runs;
mod streams;

pub(crate) use control::*;
pub(crate) use metrics::*;
pub(crate) use models::*;
pub(crate) use outputs::*;
pub(crate) use runs::*;
pub(crate) use streams::*;

#[derive(Clone)]
pub struct Auth {
    pub token: Option<String>,
    pub read_token: Option<String>,
    /// Only sends messages to HTTP stream sources.
    pub ingest_token: Option<String>,
}

#[derive(Clone)]
pub struct AppState {
    pub service: Arc<Service>,
    pub auth: Auth,
}

const MAX_BODY: usize = 1024 * 1024;
/// The largest webhook request; each stream also caps it at its batch size in bytes.
const MAX_INGEST_BODY: usize = 64 * 1024 * 1024;
const MAX_WAIT_SECONDS: u64 = 3600;
/// How long a client has to send a request's body (`MAGE_SERVICE_BODY_READ_SECONDS`, 30).
/// One that sent its headers and then stalled held a connection and a task open with no end
/// (a few of them, and the service ran out).
fn body_read_seconds() -> u64 {
    static SECONDS: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *SECONDS.get_or_init(|| {
        std::env::var("MAGE_SERVICE_BODY_READ_SECONDS")
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .filter(|v| *v > 0)
            .unwrap_or(30)
    })
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(health))
        .route("/metrics", get(metrics))
        .route("/v1/pipelines", get(pipelines))
        .route(
            "/v1/pipelines/{pipeline}/runs",
            post(create_run).get(pipeline_runs),
        )
        .route("/v1/runs", get(list_runs))
        .route("/v1/runs/{id}", get(run))
        .route("/v1/runs/{id}/logs", get(logs))
        .route("/v1/runs/{id}/output", get(output))
        .route("/v1/runs/{id}/cancel", post(cancel))
        .route("/v1/snapshot", get(snapshot))
        .route("/v1/models", get(models))
        .route("/v1/rollouts", get(rollouts))
        .route("/v1/rollouts/{model}/{action}", post(rollout_action))
        .route("/v1/audit/{model}", get(audit_records))
        .route("/v1/audit/{model}/verify", get(audit_verify))
        .route("/v1/streams", get(streams))
        .route("/v1/streams/{pipeline}", get(stream_detail))
        .route("/v1/streams/{pipeline}/tap", get(stream_tap))
        .route("/v1/streams/{pipeline}/state/{block}", get(stream_state))
        .route("/v1/streams/{pipeline}/savepoints", post(savepoint))
        .route("/v1/streams/{pipeline}/broadcast", get(broadcast_values))
        .route(
            "/v1/streams/{pipeline}/broadcast/{name}",
            put(broadcast_put).delete(broadcast_remove),
        )
        .route(
            "/v1/streams/{pipeline}/broadcast/{name}/history",
            get(broadcast_history),
        )
        .route(
            "/v1/streams/{pipeline}/messages",
            post(ingest).layer(DefaultBodyLimit::max(MAX_INGEST_BODY)),
        )
        .route("/v1/control", post(control))
        .route_layer(axum::middleware::from_fn(trace_request))
        .layer(axum::middleware::from_fn(guard_body))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .layer(axum::middleware::from_fn(answer_panics))
        .with_state(state)
}

/// A request body within its route's limit, read in `body_read_seconds()`: a body declared
/// larger is refused from its headers (413), before any of it is read, and one that does
/// not arrive in time is refused (408) instead of holding the connection.
async fn guard_body(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::http::StatusCode;
    use axum::response::IntoResponse;

    let limit = if request.uri().path().ends_with("/messages") {
        MAX_INGEST_BODY
    } else {
        MAX_BODY
    };
    let declared = request
        .headers()
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if declared.is_some_and(|length| length > limit as u64) {
        return (
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("The request body is larger than {limit} bytes."),
        )
            .into_response();
    }
    if declared == Some(0) {
        return next.run(request).await;
    }
    let (parts, body) = request.into_parts();
    let seconds = body_read_seconds();
    let read = tokio::time::timeout(
        std::time::Duration::from_secs(seconds),
        axum::body::to_bytes(body, limit),
    )
    .await;
    match read {
        Err(_) => (
            StatusCode::REQUEST_TIMEOUT,
            format!("The request body did not arrive within {seconds} s."),
        )
            .into_response(),
        Ok(Err(error)) => {
            // Past the limit (a body without a length), or a client that went away.
            let too_large = std::error::Error::source(&error)
                .is_some_and(|inner| inner.to_string().contains("length limit"));
            let status = if too_large {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            };
            (
                status,
                format!("The request body could not be read: {error}"),
            )
                .into_response()
        }
        Ok(Ok(bytes)) => {
            let request = axum::extract::Request::from_parts(parts, axum::body::Body::from(bytes));
            next.run(request).await
        }
    }
}

/// A handler that panics answers 500 with the reason: the connection was dropped without an
/// answer, and the client could not tell a bug from a network failure (I-781). The panic is
/// in the log through the panic hook.
async fn answer_panics(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse;

    match mage_stream_ports::unwind::unwinding(next.run(request)).await {
        Ok(response) => response,
        Err(panic) => (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(serde_json::json!({
                "error": format!("The service stopped this request on a bug (a panic): {panic}")
            })),
        )
            .into_response(),
    }
}

/// The span of the API request in progress: a run it submits continues its trace.
#[derive(Clone, Copy)]
pub(crate) struct RequestTrace(pub(crate) Option<SpanContext>);

/// A server span per API request, continuing the caller's `traceparent`; health checks and
/// metrics scrapes are left out.
async fn trace_request(
    route: MatchedPath,
    mut request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let route = route.as_str().to_string();
    if crate::traces::tracer().is_none() || route == "/healthz" || route == "/metrics" {
        return next.run(request).await;
    }
    let parent = request
        .headers()
        .get("traceparent")
        .and_then(|v| v.to_str().ok())
        .and_then(SpanContext::parse);
    let method = request.method().as_str().to_string();
    let mut span = Span::start(format!("{method} {route}"), Kind::Server, parent);
    span.set("http.request.method", method);
    span.set("http.route", route);
    span.set("url.path", request.uri().path().to_string());
    request
        .extensions_mut()
        .insert(RequestTrace(span.context()));
    let response = next.run(request).await;
    let status = response.status();
    span.set("http.response.status_code", i64::from(status.as_u16()));
    if status.is_server_error() {
        span.fail(status.canonical_reason().unwrap_or("server error"));
    }
    response
}

pub struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error": self.1}))).into_response()
    }
}

impl From<crate::ledger::LedgerError> for ApiError {
    fn from(error: crate::ledger::LedgerError) -> ApiError {
        ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
    }
}

type ApiResult<T> = Result<T, ApiError>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    Read,
    Write,
    /// Sending messages to a stream's HTTP source.
    Ingest,
}

fn authorize(state: &AppState, headers: &HeaderMap, access: Access) -> ApiResult<()> {
    let Some(token) = &state.auth.token else {
        return Ok(());
    };
    let provided = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim);
    let Some(provided) = provided else {
        return Err(ApiError(
            StatusCode::UNAUTHORIZED,
            "Send the service token: Authorization: Bearer <token>.".into(),
        ));
    };
    if constant_time_eq(provided, token) {
        return Ok(());
    }
    if access == Access::Read
        && let Some(read) = &state.auth.read_token
        && constant_time_eq(provided, read)
    {
        return Ok(());
    }
    if access == Access::Ingest
        && let Some(ingest) = &state.auth.ingest_token
        && constant_time_eq(provided, ingest)
    {
        return Ok(());
    }
    if state
        .auth
        .ingest_token
        .as_deref()
        .is_some_and(|ingest| constant_time_eq(provided, ingest))
    {
        return Err(ApiError(
            StatusCode::FORBIDDEN,
            "The ingest token only sends messages to streams.".into(),
        ));
    }
    if state
        .auth
        .read_token
        .as_deref()
        .is_some_and(|read| constant_time_eq(provided, read))
    {
        return Err(ApiError(
            StatusCode::FORBIDDEN,
            "The read token cannot start, cancel or change runs; use the service token.".into(),
        ));
    }
    Err(ApiError(
        StatusCode::UNAUTHORIZED,
        "The token is not valid for this service.".into(),
    ))
}

fn constant_time_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::{content_type, ipc_rows_json};
    use serde_json::json;
    use std::sync::Arc;

    #[tokio::test(flavor = "multi_thread")]
    async fn a_handler_that_panics_answers_500_and_the_server_keeps_serving() {
        let app = axum::Router::new()
            .route(
                "/boom",
                axum::routing::get(|| async {
                    let rows: Vec<u8> = Vec::new();
                    rows[3].to_string()
                }),
            )
            .route("/fine", axum::routing::get(|| async { "fine" }))
            .layer(axum::middleware::from_fn(super::answer_panics));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (status, body, after) = tokio::task::spawn_blocking(move || {
            let agent: ureq::Agent = ureq::Agent::config_builder()
                .http_status_as_error(false)
                .build()
                .into();
            let mut boom = agent.get(&format!("http://{address}/boom")).call().unwrap();
            let body = boom.body_mut().read_to_string().unwrap();
            let mut fine = agent.get(&format!("http://{address}/fine")).call().unwrap();
            (
                boom.status().as_u16(),
                body,
                fine.body_mut().read_to_string().unwrap(),
            )
        })
        .await
        .unwrap();
        assert_eq!(status, 500);
        assert!(
            body.contains("a panic") && body.contains("index out of bounds"),
            "{body}"
        );
        assert_eq!(after, "fine");
    }

    #[test]
    fn a_frame_reads_as_json_rows_compressed_or_not() {
        use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
        use arrow_ipc::writer::{FileWriter, IpcWriteOptions};

        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
            (
                "score",
                Arc::new(Float64Array::from(vec![Some(0.25), None])) as ArrayRef,
            ),
            (
                "segment",
                Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
            ),
        ])
        .unwrap();
        for compression in [None, Some(arrow_ipc::CompressionType::LZ4_FRAME)] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("output_0.arrow");
            let options = IpcWriteOptions::default()
                .try_with_compression(compression)
                .unwrap();
            let file = std::fs::File::create(&path).unwrap();
            let mut writer =
                FileWriter::try_new_with_options(file, &batch.schema(), options).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();

            assert_eq!(
                ipc_rows_json(&path).unwrap(),
                json!([
                    {"id": 1, "score": 0.25, "segment": "a"},
                    {"id": 2, "score": null, "segment": "b"},
                ])
            );
        }
    }

    #[test]
    fn outputs_are_served_with_their_media_type() {
        let cases = [
            (json!({"kind": "json"}), Some("application/json")),
            (
                json!({"kind": "frame", "format": "ipc"}),
                Some("application/vnd.apache.arrow.file"),
            ),
            (
                json!({"kind": "frame", "format": "parquet"}),
                Some("application/vnd.apache.parquet"),
            ),
            (json!({"kind": "numpy"}), Some("application/octet-stream")),
            (json!({"kind": "pickle"}), None),
        ];
        for (record, media) in cases {
            assert_eq!(content_type(&record), media, "{record}");
        }
    }
}
