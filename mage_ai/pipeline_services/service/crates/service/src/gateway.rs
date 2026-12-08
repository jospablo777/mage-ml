//! `mage-service gateway`: a reverse proxy in front of the MageML server (Tornado), the
//! first step of moving the API to Rust (ADR-0007). Every request passes through as it
//! came, Host included: bodies stream both ways without buffering, and a WebSocket upgrade
//! becomes a byte tunnel once the server agrees, so kernels and terminals work unchanged.
//! Route families move here one at a time later; until then the gateway answers nothing
//! itself, except 502 when the server does not answer, and compares its own answers for
//! the routes given with --shadow (`gateway_shadow.rs`).

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Empty, Full, combinators::BoxBody};
use hyper::body::Incoming;
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use hyper::{Request, Response, StatusCode, Uri};
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::TcpListener;

use crate::gateway_shadow::Shadow;
use crate::traces::{Kind, Span, SpanContext, Tracer};

type Body = BoxBody<Bytes, hyper::Error>;

/// Headers that describe one hop and never pass on (RFC 9110, section 7.6.1).
const HOP_BY_HOP: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

#[derive(Clone)]
struct Upstream {
    authority: String,
    client: Client<HttpConnector, Body>,
    /// Reads a shadowed route's answer again (`gateway_shadow.rs`).
    rereads: Client<HttpConnector, Empty<Bytes>>,
    shadow: Option<Arc<Shadow>>,
    /// Where API requests' spans go; None when tracing is off.
    tracer: Option<&'static Tracer>,
}

const SCHEDULER_SHADOW_EVERY: Duration = Duration::from_secs(15);

/// The gateway's own page: its shadow reads, from loopback only.
const SHADOW_REPORT: &str = "/__gateway/shadow";

/// A caller on this machine: from loopback, and not through a reverse proxy, which also
/// connects from loopback when it runs on the same host. The report carries values of the
/// answers it compared, such as a run's variables.
fn local_caller(peer: std::net::SocketAddr, headers: &HeaderMap) -> bool {
    peer.ip().is_loopback()
        && ![
            "forwarded",
            "x-forwarded-for",
            "x-real-ip",
            "x-forwarded-host",
        ]
        .iter()
        .any(|name| headers.contains_key(*name))
}

/// Exits once the process that started the gateway is gone: a stopped or killed MageML
/// server leaves no gateway holding its port.
pub fn exit_with_parent() {
    #[cfg(unix)]
    {
        let parent = std::os::unix::process::parent_id();
        std::thread::spawn(move || {
            loop {
                std::thread::sleep(Duration::from_millis(500));
                if std::os::unix::process::parent_id() != parent {
                    crate::log::info("The MageML server stopped; the gateway exits.");
                    std::process::exit(0);
                }
            }
        });
    }
}

pub async fn run(
    listen: SocketAddr,
    upstream: String,
    shadow: Option<Shadow>,
) -> Result<(), String> {
    let listener = TcpListener::bind(listen)
        .await
        .map_err(|e| format!("Could not listen on {listen}: {e}"))?;
    serve(listener, upstream, shadow, HEADER_TIMEOUT).await
}

/// How long a client may take to send a request's headers, the next request's on a kept
/// connection included; a client that trickles them (slowloris) is cut off then.
const HEADER_TIMEOUT: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

pub async fn serve(
    listener: TcpListener,
    upstream: String,
    shadow: Option<Shadow>,
    header_timeout: Duration,
) -> Result<(), String> {
    serve_traced(
        listener,
        upstream,
        shadow,
        header_timeout,
        crate::traces::tracer(),
    )
    .await
}

/// How long the gateway waits after a failed accept before the next.
const ACCEPT_ERROR_PAUSE: Duration = Duration::from_millis(100);

async fn serve_traced(
    listener: TcpListener,
    upstream: String,
    shadow: Option<Shadow>,
    header_timeout: Duration,
    tracer: Option<&'static Tracer>,
) -> Result<(), String> {
    let mut connector = HttpConnector::new();
    connector.set_nodelay(true);
    connector.set_keepalive(Some(Duration::from_secs(60)));
    connector.set_connect_timeout(Some(CONNECT_TIMEOUT));
    let upstream = Upstream {
        authority: upstream,
        client: Client::builder(TokioExecutor::new())
            .pool_idle_timeout(Duration::from_secs(90))
            .build(connector.clone()),
        rereads: Client::builder(TokioExecutor::new()).build(connector),
        shadow: shadow.map(Arc::new),
        tracer,
    };
    if let Some(shadow) = upstream.shadow.clone().filter(|s| s.shadows_scheduler()) {
        tokio::spawn(async move {
            // The scheduler looks every 10 s; every 15 s is enough to see its runs.
            let mut every = tokio::time::interval(SCHEDULER_SHADOW_EVERY);
            loop {
                every.tick().await;
                shadow.scheduler_tick().await;
            }
        });
    }
    crate::log::info(&format!(
        "Gateway on {} for the MageML server at {}",
        listener.local_addr().map_err(|e| e.to_string())?,
        upstream.authority
    ));
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(error) => {
                // Out of file descriptors (EMFILE) fails every accept at once: without a
                // pause the loop spun a core and filled the log while the load lasted.
                crate::log::warn(&format!("Gateway accept: {error}"));
                tokio::time::sleep(ACCEPT_ERROR_PAUSE).await;
                continue;
            }
        };
        let _ = stream.set_nodelay(true);
        let upstream = upstream.clone();
        tokio::spawn(async move {
            let service = hyper::service::service_fn(move |request| {
                let upstream = upstream.clone();
                async move {
                    // A bug in forwarding answers 500 instead of dropping the connection.
                    Ok::<_, Infallible>(
                        Box::pin(mage_stream_ports::unwind::unwinding(traced_forward(
                            &upstream, peer, request,
                        )))
                        .await
                        .unwrap_or_else(|panic| {
                            answer(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                &format!("The gateway stopped this request on a bug: {panic}"),
                            )
                        }),
                    )
                }
            });
            // Errors here are clients that went away; nothing to answer.
            let _ = hyper::server::conn::http1::Builder::new()
                .timer(hyper_util::rt::TokioTimer::new())
                .header_read_timeout(header_timeout)
                .serve_connection(TokioIo::new(stream), service)
                .with_upgrades()
                .await;
        });
    }
}

/// API requests are traced, except the status polling; pages, assets and WebSockets are not.
fn traced(path: &str) -> bool {
    path.starts_with("/api/") && path != "/api/statuses"
}

/// `forward` in a server span, whose `traceparent` the server's own instrumentation
/// continues. The span ends when the server's response starts.
async fn traced_forward(
    upstream: &Upstream,
    peer: SocketAddr,
    mut request: Request<Incoming>,
) -> Response<Body> {
    let path = request.uri().path().to_string();
    if upstream.tracer.is_none() || !traced(&path) || wants_upgrade(request.headers()) {
        return forward(upstream, peer, request).await;
    }
    let parent = request
        .headers()
        .get("traceparent")
        .and_then(|v| v.to_str().ok())
        .and_then(SpanContext::parse);
    // Named by the resource, without the ids after it: few names, as a route template.
    let resource = path["/api/".len()..].split('/').next().unwrap_or("");
    let method = request.method().as_str().to_string();
    let mut span = Span::start_in(
        upstream.tracer,
        format!("{method} /api/{resource}"),
        Kind::Server,
        parent,
    );
    span.set("http.request.method", method);
    span.set("url.path", path);
    if let Some(value) = span
        .traceparent()
        .and_then(|t| HeaderValue::from_str(&t).ok())
    {
        request.headers_mut().insert("traceparent", value);
    }
    let response = forward(upstream, peer, request).await;
    let status = response.status();
    span.set("http.response.status_code", i64::from(status.as_u16()));
    if status.is_server_error() {
        span.fail(status.canonical_reason().unwrap_or("server error"));
    }
    response
}

async fn forward(
    upstream: &Upstream,
    peer: SocketAddr,
    mut request: Request<Incoming>,
) -> Response<Body> {
    if request.uri().path() == SHADOW_REPORT {
        return match &upstream.shadow {
            Some(shadow) if local_caller(peer, request.headers()) => json_answer(&shadow.report()),
            _ => answer(StatusCode::NOT_FOUND, "Not found."),
        };
    }
    let shadowed = upstream
        .shadow
        .as_ref()
        .and_then(|shadow| shadow.route_for(request.method(), request.uri().path()));
    let query = request.uri().query().unwrap_or_default().to_string();
    let route_path = request.uri().path().to_string();
    let reread_uri = request.uri().clone();
    if let Some(route) = shadowed
        && let Some(own) = serve_shadowed(
            upstream,
            route,
            &route_path,
            &query,
            &reread_uri,
            request.headers(),
        )
        .await
    {
        return own;
    }
    let upgrade = wants_upgrade(request.headers());
    let client_side = upgrade.then(|| hyper::upgrade::on(&mut request));
    // Every other API request's authorization, decided from the recorded policies.
    let method = request.method().clone();
    let authz_read = shadowed.is_none()
        && !upgrade
        && route_path.starts_with("/api/")
        && matches!(
            method,
            hyper::Method::GET | hyper::Method::POST | hyper::Method::PUT | hyper::Method::DELETE
        )
        && upstream
            .shadow
            .as_ref()
            .is_some_and(|shadow| shadow.shadows_authorization());
    let (mut parts, body) = request.into_parts();
    if shadowed.is_some() || authz_read {
        // Compared as JSON, so the server sends it uncompressed.
        parts.headers.remove(header::ACCEPT_ENCODING);
    }
    // A write's JSON payload is read whole, for the attributes it writes; any other body
    // (a file upload) goes through as it comes, and the request is not counted.
    let json_payload = authz_read
        && method != hyper::Method::GET
        && parts
            .headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_none_or(|t| t.starts_with("application/json") || t.starts_with("text/plain"));
    let authz_read = authz_read && (method == hyper::Method::GET || json_payload);
    let (body, payload) = if json_payload {
        match body.collect().await {
            Ok(collected) => {
                let bytes = collected.to_bytes();
                (full(bytes.clone()), bytes)
            }
            Err(error) => {
                return answer(StatusCode::BAD_REQUEST, &format!("{error}"));
            }
        }
    } else {
        (body.boxed(), hyper::body::Bytes::new())
    };
    // MAGE_GATEWAY_AUTHZ=enforce: a request the recorded policies refuse is answered here,
    // as the server would, without reaching it. Allowed and undecided ones go on.
    if authz_read
        && crate::gateway_policy::enforce()
        && let Some(shadow) = &upstream.shadow
        && let Some(decision) = shadow
            .authorize(&method, &route_path, &query, &parts.headers, &payload)
            .await
        && !decision.allowed
    {
        shadow.count_refused(&decision);
        return refused(&decision);
    }
    let reread_headers = parts.headers.clone();
    let path = parts
        .uri
        .path_and_query()
        .map_or("/", axum::http::uri::PathAndQuery::as_str);
    parts.uri = match Uri::try_from(format!("http://{}{path}", upstream.authority)) {
        Ok(uri) => uri,
        Err(error) => return answer(StatusCode::BAD_REQUEST, &format!("{error}")),
    };
    strip_hop_by_hop(&mut parts.headers, upgrade);
    forwarded_for(&mut parts.headers, peer);

    let response = match upstream
        .client
        .request(Request::from_parts(parts, body))
        .await
    {
        Ok(response) => response,
        Err(error) => {
            crate::log::warn(&format!(
                "Gateway: the MageML server did not answer: {error}"
            ));
            return answer(
                StatusCode::BAD_GATEWAY,
                "The MageML server behind the gateway did not answer.",
            );
        }
    };
    if let Some(client_side) = client_side
        && response.status() == StatusCode::SWITCHING_PROTOCOLS
    {
        return upgraded(client_side, response);
    }
    let (mut parts, body) = response.into_parts();
    strip_hop_by_hop(&mut parts.headers, false);
    if let (Some(route), Some(shadow)) = (shadowed, &upstream.shadow)
        && parts.status == StatusCode::OK
    {
        let Some(served) = whole_answer(body).await else {
            return answer(
                StatusCode::BAD_GATEWAY,
                "The MageML server's answer broke off.",
            );
        };
        if let Some(permit) = shadow.comparison_permit(route) {
            let (shadow, compared) = (shadow.clone(), served.clone());
            let reread = reread(upstream, &reread_uri, &reread_headers);
            tokio::spawn(async move {
                shadow
                    .compare(
                        route,
                        &route_path,
                        &query,
                        &compared,
                        &reread_headers,
                        reread,
                    )
                    .await;
                drop(permit);
            });
        }
        return Response::from_parts(parts, full(served));
    }
    let json = parts
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|t| t.starts_with("application/json"));
    if let Some(shadow) = &upstream.shadow
        && authz_read
        && json
        && parts.status == StatusCode::OK
        && !parts.headers.contains_key(header::CONTENT_ENCODING)
    {
        let Some(served) = whole_answer(body).await else {
            return answer(
                StatusCode::BAD_GATEWAY,
                "The MageML server's answer broke off.",
            );
        };
        if let Some(permit) = shadow.comparison_permit("authorization") {
            let (shadow, compared) = (shadow.clone(), served.clone());
            tokio::spawn(async move {
                shadow
                    .compare_authorization(
                        &method,
                        &route_path,
                        &query,
                        &reread_headers,
                        &payload,
                        &compared,
                    )
                    .await;
                drop(permit);
            });
        }
        return Response::from_parts(parts, full(served));
    }
    Response::from_parts(parts, body.boxed())
}

/// A shadowed route the gateway answers itself, from the database or the files; the
/// server's answer for the same request is compared in the background when its checks
/// call for it. None leaves the request to the server.
async fn serve_shadowed(
    upstream: &Upstream,
    route: &'static str,
    route_path: &str,
    query: &str,
    uri: &Uri,
    request_headers: &HeaderMap,
) -> Option<Response<Body>> {
    let shadow = upstream.shadow.as_ref()?;
    let own = shadow
        .serve(route, route_path, query, request_headers)
        .await?;
    if shadow.check_served(route)
        && let Some(permit) = shadow.comparison_permit(route)
    {
        let mut headers = request_headers.clone();
        strip_hop_by_hop(&mut headers, false);
        headers.remove(header::ACCEPT_ENCODING);
        let (shadow, path, query) = (shadow.clone(), route_path.to_string(), query.to_string());
        let reread = reread(upstream, uri, &headers);
        tokio::spawn(async move {
            if let Some(answer) = reread().await {
                shadow
                    .compare(route, &path, &query, &answer, &headers, reread)
                    .await;
            }
            drop(permit);
        });
    }
    Some(served_json(&own, request_headers))
}

/// A switch of protocols (a terminal's websocket): both sides joined once both upgraded.
fn upgraded(
    client_side: hyper::upgrade::OnUpgrade,
    mut response: Response<Incoming>,
) -> Response<Body> {
    let server_side = hyper::upgrade::on(&mut response);
    tokio::spawn(async move {
        if let (Ok(client), Ok(server)) = tokio::join!(client_side, server_side) {
            let (mut client, mut server) = (TokioIo::new(client), TokioIo::new(server));
            let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
        }
    });
    let (parts, body) = response.into_parts();
    Response::from_parts(parts, body.boxed())
}

/// The server's whole answer; None, logged, when it broke off.
async fn whole_answer(body: Incoming) -> Option<Bytes> {
    body.collect()
        .await
        .inspect_err(|error| {
            crate::log::warn(&format!("Gateway: reading the server's answer: {error}"));
        })
        .ok()
        .map(http_body_util::Collected::to_bytes)
}

/// A body read whole.
fn full(bytes: Bytes) -> Body {
    Full::new(bytes).map_err(|never| match never {}).boxed()
}

/// The same GET again, with the same headers, for a shadow read to compare once more.
fn reread(upstream: &Upstream, uri: &Uri, headers: &HeaderMap) -> crate::gateway_shadow::Reread {
    let (client, headers) = (upstream.rereads.clone(), headers.clone());
    let target = format!(
        "http://{}{}",
        upstream.authority,
        uri.path_and_query()
            .map_or("/", axum::http::uri::PathAndQuery::as_str)
    );
    Box::new(move || {
        let (client, headers, target) = (client.clone(), headers.clone(), target.clone());
        Box::pin(async move {
            let mut request = Request::get(target).body(Empty::new()).ok()?;
            *request.headers_mut() = headers;
            let response = client.request(request).await.ok()?;
            if response.status() != StatusCode::OK {
                return None;
            }
            Some(
                response
                    .into_body()
                    .collect()
                    .await
                    .ok()?
                    .to_bytes()
                    .to_vec(),
            )
        })
    })
}

/// An answer of the gateway's own, with the headers MageML's server sends with JSON: its
/// CORS headers and an `ETag` (the body's SHA-1, as Tornado makes it), 304 when it matches.
fn served_json(value: &serde_json::Value, request: &HeaderMap) -> Response<Body> {
    let body = value.to_string();
    let digest = ring::digest::digest(&ring::digest::SHA1_FOR_LEGACY_USE_ONLY, body.as_bytes());
    let etag = format!("\"{}\"", mage_num::hex(digest.as_ref()));
    let not_modified = request
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',')
                .any(|tag| tag.trim().trim_start_matches("W/") == etag)
        });
    let mut response = if not_modified {
        let mut response = Response::new(
            Full::new(Bytes::new())
                .map_err(|never| match never {})
                .boxed(),
        );
        *response.status_mut() = StatusCode::NOT_MODIFIED;
        response
    } else {
        json_answer(value)
    };
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(
        "access-control-allow-headers",
        HeaderValue::from_static("*"),
    );
    headers.insert(
        "access-control-allow-methods",
        HeaderValue::from_static("DELETE, GET, PATCH, POST, PUT, OPTIONS"),
    );
    headers.insert("access-control-allow-origin", HeaderValue::from_static("*"));
    if let Ok(value) = HeaderValue::try_from(etag) {
        headers.insert(header::ETAG, value);
    }
    response
}

fn json_answer(value: &serde_json::Value) -> Response<Body> {
    let mut response = answer(StatusCode::OK, "");
    *response.body_mut() = Full::new(Bytes::from(value.to_string()))
        .map_err(|never| match never {})
        .boxed();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

fn wants_upgrade(headers: &HeaderMap) -> bool {
    headers.contains_key(header::UPGRADE)
        && headers
            .get_all(header::CONNECTION)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|v| v.split(','))
            .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
}

/// Drops the hop-by-hop headers and those the Connection header names; an upgrade keeps
/// Connection and Upgrade, which ask the server to switch.
fn strip_hop_by_hop(headers: &mut HeaderMap, upgrade: bool) {
    let named: Vec<HeaderName> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|token| HeaderName::try_from(token.trim()).ok())
        .collect();
    for name in named {
        if !(upgrade && name == header::UPGRADE) {
            headers.remove(name);
        }
    }
    for name in HOP_BY_HOP {
        if upgrade && (*name == "connection" || *name == "upgrade") {
            continue;
        }
        headers.remove(*name);
    }
}

/// X-Forwarded-For gains the client's address and X-Real-Ip is that address, replacing
/// what the client sent, so the server can log who asked.
fn forwarded_for(headers: &mut HeaderMap, peer: SocketAddr) {
    let ip = peer.ip().to_string();
    let chain = match headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()) {
        Some(earlier) => format!("{earlier}, {ip}"),
        None => ip.clone(),
    };
    if let Ok(value) = HeaderValue::try_from(chain) {
        headers.insert("x-forwarded-for", value);
    }
    if let Ok(value) = HeaderValue::try_from(ip) {
        headers.insert("x-real-ip", value);
    }
}

/// The server's answer to a request its policies refuse: status 200 with a 403 error, the
/// shape `BaseHandler.write_error` writes for an `ApiError`.
fn refused(decision: &crate::gateway_shadow::Decision) -> Response<Body> {
    let message = format!(
        "Unauthorized access: the {} role may not {} {}{}.",
        decision.role,
        decision.action,
        decision.resource,
        if decision.names.is_empty() && decision.attributes.is_empty() {
            ""
        } else {
            " with the query or attributes sent"
        },
    );
    let body = serde_json::json!({
        "error": {
            "code": 403,
            "exception": message,
            "message": message,
            "type": "unauthorized_access",
        },
        "url_parameters": {},
    });
    let mut response = Response::new(
        Full::new(Bytes::from(body.to_string()))
            .map_err(|never| match never {})
            .boxed(),
    );
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

fn answer(status: StatusCode, message: &str) -> Response<Body> {
    let mut response = Response::new(
        Full::new(Bytes::from(format!("{message}\n")))
            .map_err(|never| match never {})
            .boxed(),
    );
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_refusal_has_the_servers_shape() {
        let decision = crate::gateway_shadow::Decision {
            action: "create",
            allowed: false,
            attributes: vec!["name".into()],
            key: "pipelines create".into(),
            names: vec![],
            resource: "pipelines".into(),
            role: "viewer",
        };
        let response = refused(&decision);
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["error"]["code"], 403);
        assert_eq!(value["error"]["type"], "unauthorized_access");
        assert_eq!(
            value["error"]["message"],
            "Unauthorized access: the viewer role may not create pipelines with the query or \
             attributes sent."
        );
        assert_eq!(crate::gateway_policy::server_decision(&body), Some(false));
    }

    #[test]
    fn hop_by_hop_headers_stop_and_an_upgrade_keeps_its_two() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONNECTION,
            HeaderValue::from_static("keep-alive, x-private"),
        );
        headers.insert("keep-alive", HeaderValue::from_static("timeout=5"));
        headers.insert("x-private", HeaderValue::from_static("1"));
        headers.insert(
            header::TRANSFER_ENCODING,
            HeaderValue::from_static("chunked"),
        );
        headers.insert(header::COOKIE, HeaderValue::from_static("a=1"));
        strip_hop_by_hop(&mut headers, false);
        assert_eq!(headers.keys().collect::<Vec<_>>(), [header::COOKIE]);

        let mut headers = HeaderMap::new();
        headers.insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
        headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
        assert!(wants_upgrade(&headers));
        strip_hop_by_hop(&mut headers, true);
        assert!(headers.contains_key(header::CONNECTION));
        assert!(headers.contains_key(header::UPGRADE));
    }

    use std::time::Instant;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    /// A server that echoes the request, streams /slow in two chunks half a second apart,
    /// and switches /tunnel to a protocol that answers each read in capitals.
    async fn upstream() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let service =
                        hyper::service::service_fn(|mut request: Request<Incoming>| async move {
                            let path = request.uri().path().to_string();
                            if path == "/tunnel" {
                                let upgraded = hyper::upgrade::on(&mut request);
                                tokio::spawn(async move {
                                    let mut io = TokioIo::new(upgraded.await.unwrap());
                                    let mut buffer = [0u8; 64];
                                    while let Ok(n) = io.read(&mut buffer).await {
                                        if n == 0 {
                                            break;
                                        }
                                        let loud = buffer[..n].to_ascii_uppercase();
                                        io.write_all(&loud).await.unwrap();
                                    }
                                });
                                let mut response = Response::new(
                                    Full::new(Bytes::new())
                                        .map_err(|never| match never {})
                                        .boxed(),
                                );
                                *response.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
                                response.headers_mut().insert(
                                    header::CONNECTION,
                                    HeaderValue::from_static("upgrade"),
                                );
                                response
                                    .headers_mut()
                                    .insert(header::UPGRADE, HeaderValue::from_static("shout"));
                                return Ok::<_, Infallible>(response);
                            }
                            if path == "/slow" {
                                let (sender, receiver) = tokio::sync::mpsc::channel(2);
                                tokio::spawn(async move {
                                    let _ = sender.send(Bytes::from("first;")).await;
                                    tokio::time::sleep(Duration::from_millis(500)).await;
                                    let _ = sender.send(Bytes::from("second")).await;
                                });
                                let body = ChannelBody(receiver);
                                return Ok(Response::new(body.boxed()));
                            }
                            let traceparent = request
                                .headers()
                                .get("traceparent")
                                .map(|v| format!(" traceparent={}", v.to_str().unwrap()))
                                .unwrap_or_default();
                            let head = format!(
                                "{} {} host={} real={} forwarded={}{traceparent} body=",
                                request.method(),
                                request.uri(),
                                request.headers()[header::HOST].to_str().unwrap(),
                                request.headers()["x-real-ip"].to_str().unwrap(),
                                request.headers()["x-forwarded-for"].to_str().unwrap(),
                            );
                            let body = request.into_body().collect().await.unwrap().to_bytes();
                            let mut text = head.into_bytes();
                            text.extend_from_slice(&body);
                            Ok(Response::new(
                                Full::new(Bytes::from(text))
                                    .map_err(|never| match never {})
                                    .boxed(),
                            ))
                        });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .with_upgrades()
                        .await;
                });
            }
        });
        address
    }

    /// A body whose chunks arrive on a channel, as a server writes them.
    struct ChannelBody(tokio::sync::mpsc::Receiver<Bytes>);

    impl hyper::body::Body for ChannelBody {
        type Data = Bytes;
        type Error = hyper::Error;

        fn poll_frame(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<hyper::body::Frame<Bytes>, hyper::Error>>> {
            self.0
                .poll_recv(cx)
                .map(|chunk| chunk.map(|bytes| Ok(hyper::body::Frame::data(bytes))))
        }
    }

    async fn gateway(upstream: SocketAddr) -> SocketAddr {
        traced_gateway(upstream, None).await
    }

    async fn traced_gateway(upstream: SocketAddr, tracer: Option<&'static Tracer>) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(serve_traced(
            listener,
            upstream.to_string(),
            None,
            Duration::from_millis(300),
            tracer,
        ));
        address
    }

    #[tokio::test]
    async fn an_api_request_is_a_span_the_server_continues() {
        let (url, received) = crate::traces::testing::collector();
        let tracer = crate::traces::testing::tracer(&url);
        let through = traced_gateway(upstream().await, Some(tracer)).await;
        let caller = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let text = exchange(
            through,
            &format!(
                "GET /api/pipelines/p1/blocks HTTP/1.1\r\nHost: h\r\ntraceparent: {caller}\r\n\
                 Connection: close\r\n\r\n"
            ),
        )
        .await;
        // Not traced: status polling and pages.
        exchange(
            through,
            "GET /api/statuses HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n",
        )
        .await;
        let page = exchange(
            through,
            "GET /pipelines HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(!page.contains("traceparent="), "{page}");
        tracer.flush(Duration::from_secs(5));

        let body = received.recv_timeout(Duration::from_secs(5)).unwrap();
        let spans = body["resourceSpans"][0]["scopeSpans"][0]["spans"]
            .as_array()
            .unwrap()
            .clone();
        assert_eq!(spans.len(), 1, "{spans:?}");
        let span = &spans[0];
        assert_eq!(span["name"], "GET /api/pipelines");
        assert_eq!(span["traceId"], "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(span["parentSpanId"], "00f067aa0ba902b7");
        // The server gets the gateway's span as its parent.
        let forwarded = format!(
            "traceparent=00-4bf92f3577b34da6a3ce929d0e0e4736-{}-01",
            span["spanId"].as_str().unwrap()
        );
        assert!(text.contains(&forwarded), "{text}");
    }

    async fn exchange(address: SocketAddr, request: &str) -> String {
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut text = String::new();
        stream.read_to_string(&mut text).await.unwrap();
        text
    }

    #[tokio::test]
    async fn a_request_passes_through_with_its_host_body_and_the_clients_address() {
        let through = gateway(upstream().await).await;
        let text = exchange(through, "POST /api/runs?x=1 HTTP/1.1\r\nHost: mage.example\r\nX-Real-Ip: 6.6.6.6\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello").await;
        assert!(text.starts_with("HTTP/1.1 200"), "{text}");
        assert!(
            text.ends_with(
                "POST /api/runs?x=1 host=mage.example real=127.0.0.1 forwarded=127.0.0.1 body=hello"
            ),
            "{text}"
        );
    }

    #[tokio::test]
    async fn a_response_streams_without_waiting_for_its_end() {
        let through = gateway(upstream().await).await;
        let mut stream = TcpStream::connect(through).await.unwrap();
        stream
            .write_all(b"GET /slow HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let start = Instant::now();
        let mut seen = Vec::new();
        let mut buffer = [0u8; 256];
        while !String::from_utf8_lossy(&seen).contains("first;") {
            let n = stream.read(&mut buffer).await.unwrap();
            assert!(n > 0, "{}", String::from_utf8_lossy(&seen));
            seen.extend_from_slice(&buffer[..n]);
        }
        assert!(
            start.elapsed() < Duration::from_millis(400),
            "the first chunk waited for the last"
        );
        stream.read_to_end(&mut seen).await.unwrap();
        assert!(String::from_utf8_lossy(&seen).contains("second"));
    }

    #[tokio::test]
    async fn an_upgrade_becomes_a_tunnel() {
        let through = gateway(upstream().await).await;
        let mut stream = TcpStream::connect(through).await.unwrap();
        stream
            .write_all(
                b"GET /tunnel HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\nUpgrade: shout\r\n\r\n",
            )
            .await
            .unwrap();
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).await.unwrap();
            head.push(byte[0]);
        }
        let head = String::from_utf8(head).unwrap();
        assert!(head.starts_with("HTTP/1.1 101"), "{head}");
        assert!(
            head.to_ascii_lowercase().contains("upgrade: shout"),
            "{head}"
        );
        for word in ["kernel", "terminal"] {
            stream.write_all(word.as_bytes()).await.unwrap();
            let mut echoed = vec![0u8; word.len()];
            stream.read_exact(&mut echoed).await.unwrap();
            assert_eq!(echoed, word.to_ascii_uppercase().as_bytes());
        }
    }

    #[tokio::test]
    async fn a_client_that_trickles_its_headers_is_cut_off() {
        let through = gateway(upstream().await).await;
        let mut stream = TcpStream::connect(through).await.unwrap();
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: h\r\n")
            .await
            .unwrap();
        let start = Instant::now();
        let mut rest = Vec::new();
        // The gateway answers 408 or closes; either way the read ends.
        let _ = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut rest)).await;
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "the connection stayed open"
        );
    }

    #[tokio::test]
    async fn a_server_that_does_not_answer_is_a_502() {
        let closed = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        let through = gateway(closed).await;
        let text = exchange(
            through,
            "GET / HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(text.starts_with("HTTP/1.1 502"), "{text}");
        assert!(text.contains("did not answer"));
    }

    #[test]
    fn the_report_is_for_callers_on_this_machine_only() {
        let local: std::net::SocketAddr = "127.0.0.1:5000".parse().unwrap();
        let remote: std::net::SocketAddr = "10.0.0.8:5000".parse().unwrap();
        let none = HeaderMap::new();
        assert!(local_caller(local, &none));
        assert!(!local_caller(remote, &none));
        // A reverse proxy on the same host connects from loopback too.
        let mut proxied = HeaderMap::new();
        proxied.insert("x-forwarded-for", "203.0.113.9".parse().unwrap());
        assert!(!local_caller(local, &proxied));
    }

    #[test]
    fn the_client_address_replaces_a_claimed_one() {
        let mut headers = HeaderMap::new();
        headers.insert("x-real-ip", HeaderValue::from_static("10.0.0.1"));
        headers.insert("x-forwarded-for", HeaderValue::from_static("203.0.113.9"));
        forwarded_for(&mut headers, "192.0.2.4:5000".parse().unwrap());
        assert_eq!(headers["x-real-ip"], "192.0.2.4");
        assert_eq!(headers["x-forwarded-for"], "203.0.113.9, 192.0.2.4");
    }
}
