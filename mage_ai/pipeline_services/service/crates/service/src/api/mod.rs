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
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .with_state(state)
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

#[derive(PartialEq)]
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
