//! The LLM gateway for pipeline blocks (`LLM_GATEWAY.md`): a chat request in OpenAI's form
//! names a model of the project's routes; the gateway checks the run's and the pipeline's
//! spending, redacts what the settings name, answers from the cache when the request is
//! deterministic, and tries the model's providers in order, the next on 429, 5xx or a
//! timeout. Each call's tokens and cost are recorded with its run, pipeline and block.
#![cfg_attr(
    test,
    allow(
        clippy::float_cmp,
        reason = "tests compare exact, deterministic results"
    )
)]

pub mod metrics;
pub mod providers;
pub mod redact;
pub mod settings;
pub mod store;

use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use serde_json::Value;
use sha2::{Digest, Sha256};

pub use settings::Settings;
use store::{Call, Store};

/// Who asks: the run, pipeline and block a call is counted for.
#[derive(Debug, Clone, Default)]
pub struct Context {
    pub run: Option<String>,
    pub pipeline: Option<String>,
    pub block: Option<String>,
}

#[derive(Debug, PartialEq)]
pub struct GatewayError {
    pub status: u16,
    pub message: String,
}

fn error(status: u16, message: impl Into<String>) -> GatewayError {
    GatewayError {
        status,
        message: message.into(),
    }
}

/// How a call was answered.
#[derive(Debug, Clone)]
pub struct Answered {
    pub route: String,
    pub cost_usd: f64,
    pub cached: bool,
}

pub struct Gateway {
    settings: Settings,
    store: Store,
    /// Per route, the requests left in its minute (a token bucket).
    buckets: Mutex<HashMap<String, (f64, Instant)>>,
    metrics: metrics::Metrics,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

impl Gateway {
    pub fn open(settings: Settings, data: &Path) -> Result<Gateway, String> {
        std::fs::create_dir_all(data).map_err(|e| format!("{}: {e}", data.display()))?;
        Ok(Gateway {
            settings,
            store: Store::open(&data.join("llm.db"))?,
            buckets: Mutex::new(HashMap::new()),
            metrics: metrics::Metrics::default(),
        })
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    /// The gateway's Prometheus metrics.
    pub fn metrics(&self) -> String {
        self.metrics.text()
    }

    /// Whether the route may take one more request this minute.
    fn admit(&self, route: &settings::Route) -> bool {
        let Some(per_minute) = route.requests_per_minute else {
            return true;
        };
        let mut buckets = self
            .buckets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (tokens, at) = buckets
            .entry(route.label())
            .or_insert((f64::from(per_minute), Instant::now()));
        let refill = at.elapsed().as_secs_f64() * f64::from(per_minute) / 60.0;
        *tokens = (*tokens + refill).min(f64::from(per_minute));
        *at = Instant::now();
        if *tokens >= 1.0 {
            *tokens -= 1.0;
            true
        } else {
            false
        }
    }

    fn check_limits(&self, context: &Context) -> Result<(), GatewayError> {
        if let (Some(limit), Some(run)) = (self.settings.run_usd, &context.run) {
            let spent = self.store.spent("run", run, 0).map_err(|e| error(500, e))?;
            if spent >= limit {
                self.metrics.refused(context.pipeline.as_deref(), "run_usd");
                return Err(error(
                    429,
                    format!(
                        "Run {run} spent ${spent:.4} on LLM calls, its limit (run_usd) is ${limit}."
                    ),
                ));
            }
        }
        if let (Some(limit), Some(pipeline)) = (self.settings.pipeline_day_usd, &context.pipeline) {
            let day = now_ms() - now_ms().rem_euclid(86_400_000);
            let spent = self
                .store
                .spent("pipeline", pipeline, day)
                .map_err(|e| error(500, e))?;
            if spent >= limit {
                self.metrics.refused(Some(pipeline), "pipeline_day_usd");
                return Err(error(
                    429,
                    format!(
                        "Pipeline {pipeline} spent ${spent:.4} on LLM calls today (UTC), its \
                         limit (pipeline_day_usd) is ${limit}."
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Answers a chat request in OpenAI's form.
    pub fn chat(
        &self,
        mut request: Value,
        context: &Context,
    ) -> Result<(Value, Answered), GatewayError> {
        let started = Instant::now();
        let model = request
            .get("model")
            .and_then(Value::as_str)
            .ok_or_else(|| error(400, "The request names no model."))?
            .to_string();
        let routes = self.settings.routes.get(&model).ok_or_else(|| {
            let names: Vec<&str> = self.settings.routes.keys().map(String::as_str).collect();
            error(
                400,
                format!(
                    "No model {model} in llm.yaml; its models are {}.",
                    names.join(", ")
                ),
            )
        })?;
        if request.get("stream").and_then(Value::as_bool) == Some(true) {
            return Err(error(
                400,
                "Streamed answers are not served yet; ask without stream.",
            ));
        }
        if !request.get("messages").is_some_and(Value::is_array) {
            return Err(error(400, "The request has no messages."));
        }
        let asked_cache = request
            .as_object_mut()
            .and_then(|o| o.remove("cache"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        self.check_limits(context)?;
        let mut redacted = redact::Redacted::default();
        if let Some(messages) = request.get_mut("messages") {
            redacted.messages(&self.settings.redact, messages);
        }

        let deterministic =
            asked_cache || request.get("temperature").and_then(Value::as_f64) == Some(0.0);
        let cache_key = match (self.settings.cache_ttl_seconds, deterministic) {
            (Some(_), true) => Some(hex::encode(Sha256::digest(request.to_string().as_bytes()))),
            _ => None,
        };
        let record =
            |route: &str, prompt: u64, completion: u64, cost: f64, cached: bool, status: &str| {
                self.metrics.call(
                    context.pipeline.as_deref(),
                    route,
                    status,
                    prompt,
                    completion,
                    cost,
                    started.elapsed().as_secs_f64(),
                );
                let recorded = self.store.record(&Call {
                    at_ms: now_ms(),
                    run: context.run.clone(),
                    pipeline: context.pipeline.clone(),
                    block: context.block.clone(),
                    model: model.clone(),
                    route: route.to_string(),
                    prompt_tokens: prompt,
                    completion_tokens: completion,
                    cost_usd: cost,
                    cached,
                    latency_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    status: status.to_string(),
                });
                // The answer still goes back; the run's spending is unknown to its limit.
                if let Err(problem) = recorded {
                    mage_log::warn(&format!(
                        "The LLM call of run {} on {route} was not recorded in llm.db: \
                         {problem}",
                        context.run.as_deref().unwrap_or("(none)")
                    ));
                }
            };
        if let (Some(key), Some(ttl)) = (&cache_key, self.settings.cache_ttl_seconds)
            && let Ok(Some(text)) = self.store.cached(key, now_ms() - ttl.cast_signed() * 1000)
            && let Ok(mut answer) = serde_json::from_str::<Value>(&text)
        {
            restore(&mut answer, &redacted);
            let route = format!("cache:{model}");
            record(&route, 0, 0, 0.0, true, "ok");
            return Ok((
                answer,
                Answered {
                    route,
                    cost_usd: 0.0,
                    cached: true,
                },
            ));
        }

        let mut last = None;
        for route in routes {
            if !self.admit(route) {
                last = Some(error(
                    429,
                    format!("{} is at its requests_per_minute.", route.label()),
                ));
                continue;
            }
            match providers::chat(route, &request) {
                Ok(answer) => {
                    let cost = route.cost(answer.prompt_tokens, answer.completion_tokens);
                    record(
                        &route.label(),
                        answer.prompt_tokens,
                        answer.completion_tokens,
                        cost,
                        false,
                        "ok",
                    );
                    if let (Some(key), Some(ttl)) = (&cache_key, self.settings.cache_ttl_seconds)
                        && let Err(problem) = self.store.cache(
                            key,
                            &answer.body.to_string(),
                            now_ms(),
                            now_ms() - ttl.cast_signed() * 1000,
                        )
                    {
                        mage_log::warn(&format!("An LLM answer was not cached: {problem}"));
                    }
                    let mut body = answer.body;
                    restore(&mut body, &redacted);
                    return Ok((
                        body,
                        Answered {
                            route: route.label(),
                            cost_usd: cost,
                            cached: false,
                        },
                    ));
                }
                Err(failure) => {
                    record(
                        &route.label(),
                        0,
                        0,
                        0.0,
                        false,
                        &format!("error {}", failure.status),
                    );
                    if !failure.next {
                        return Err(error(failure.status, failure.message));
                    }
                    last = Some(error(failure.status, failure.message));
                }
            }
        }
        let last = last.unwrap_or_else(|| error(502, "No route answered."));
        Err(error(
            if last.status == 429 { 429 } else { 502 },
            format!("No route of {model} answered; the last: {}", last.message),
        ))
    }
}

/// The originals back in the answer's messages.
fn restore(answer: &mut Value, redacted: &redact::Redacted) {
    if redacted.originals.is_empty() {
        return;
    }
    // get_mut, not indexing: indexing a value that is not an object panics.
    let choices = answer.get_mut("choices").and_then(Value::as_array_mut);
    for choice in choices.into_iter().flatten() {
        if let Some(Value::String(text)) =
            choice.get_mut("message").and_then(|m| m.get_mut("content"))
        {
            *text = redacted.restore(text);
        }
    }
}

#[cfg(test)]
mod tests;
