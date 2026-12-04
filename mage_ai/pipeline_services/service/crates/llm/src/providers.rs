//! The providers' APIs: a chat request in OpenAI's form goes to the route's endpoint, and
//! its answer comes back with the tokens used. Most providers serve this API; one that does
//! not gets its own adapter here.

use std::time::Duration;

use serde_json::Value;

use crate::settings::{Provider, Route};

/// Why a route did not answer: `next` says whether the next route may (429, 5xx, a
/// timeout or a connection that failed) or the request itself is wrong.
#[derive(Debug)]
pub struct Failure {
    pub status: u16,
    pub message: String,
    pub next: bool,
}

pub struct Answer {
    pub body: Value,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
}

fn agent(route: &Route) -> ureq::Agent {
    ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(route.timeout_seconds)))
        .http_status_as_error(false)
        .build()
        .into()
}

fn key(route: &Route) -> Result<Option<String>, Failure> {
    match &route.api_key_env {
        None => Ok(None),
        Some(name) => std::env::var(name).map(Some).map_err(|_| Failure {
            status: 500,
            message: format!("{} has no key: {name} is not set", route.label()),
            next: true,
        }),
    }
}

fn send(
    route: &Route,
    url: &str,
    headers: &[(&str, String)],
    body: &Value,
) -> Result<Value, Failure> {
    let mut request = agent(route).post(url);
    for (name, value) in headers {
        request = request.header(*name, value);
    }
    let mut response = request.send_json(body).map_err(|e| Failure {
        status: 502,
        message: format!("{}: {e}", route.label()),
        next: true,
    })?;
    let status = response.status().as_u16();
    let text = response.body_mut().read_to_string().unwrap_or_default();
    if status >= 400 {
        return Err(Failure {
            status,
            message: format!(
                "{} answered {status}: {}",
                route.label(),
                text.chars().take(500).collect::<String>()
            ),
            next: next_route_may_answer(status),
        });
    }
    let answer: Value = serde_json::from_str(&text).map_err(|e| Failure {
        status: 502,
        message: format!("{} answered what is not JSON: {e}", route.label()),
        next: true,
    })?;
    // An answer is an object with choices; anything else (an array, a string) is the
    // route's failure, not a block's crash.
    if !answer.get("choices").is_some_and(Value::is_array) {
        return Err(Failure {
            status: 502,
            message: format!(
                "{} answered JSON without choices: {}",
                route.label(),
                text.chars().take(200).collect::<String>()
            ),
            next: true,
        });
    }
    Ok(answer)
}

/// Whether another route may answer what this one refused: a refused key (401, 403), a
/// model the provider lacks (404), a timeout (408), a conflict (409), its limits (429) or
/// its failure (5xx) are the route's; 400, 413 and 422 are the request's, and every route
/// would refuse it.
fn next_route_may_answer(status: u16) -> bool {
    matches!(status, 401 | 403 | 404 | 408 | 409 | 429) || status >= 500
}

fn tokens(value: &Value, key: &str) -> u64 {
    value.get(key).and_then(Value::as_u64).unwrap_or(0)
}

pub fn chat(route: &Route, request: &Value) -> Result<Answer, Failure> {
    match route.provider {
        Provider::OpenAi => {
            let mut body = request.clone();
            body["model"] = Value::String(route.model.clone());
            let headers: Vec<(&str, String)> = key(route)?
                .map(|k| vec![("Authorization", format!("Bearer {k}"))])
                .unwrap_or_default();
            let answer = send(
                route,
                &format!("{}/chat/completions", route.base_url),
                &headers,
                &body,
            )?;
            let usage = answer.get("usage").cloned().unwrap_or(Value::Null);
            Ok(Answer {
                prompt_tokens: tokens(&usage, "prompt_tokens"),
                completion_tokens: tokens(&usage, "completion_tokens"),
                body: answer,
            })
        }
    }
}
