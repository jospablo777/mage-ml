//! The gateway's Prometheus metrics since it started: calls, tokens, cost and time per
//! pipeline and route, and the calls refused by a budget. Counts only: no run ids (they
//! would grow without bound) and no request text.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::Mutex;

#[derive(Debug, Default, Clone)]
struct Counts {
    calls: u64,
    prompt_tokens: u64,
    completion_tokens: u64,
    cost_usd: f64,
    seconds: f64,
}

#[derive(Default)]
pub struct Metrics {
    /// (pipeline, route, status) to its counts.
    calls: Mutex<BTreeMap<(String, String, String), Counts>>,
    /// (pipeline, limit) to the calls it refused.
    refused: Mutex<BTreeMap<(String, String), u64>>,
}

/// A label value as Prometheus' text format writes it.
fn label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

impl Metrics {
    #[allow(clippy::too_many_arguments)]
    pub fn call(
        &self,
        pipeline: Option<&str>,
        route: &str,
        status: &str,
        prompt_tokens: u64,
        completion_tokens: u64,
        cost_usd: f64,
        seconds: f64,
    ) {
        let mut calls = self
            .calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let counts = calls
            .entry((
                pipeline.unwrap_or("").to_string(),
                route.to_string(),
                status.to_string(),
            ))
            .or_default();
        counts.calls += 1;
        counts.prompt_tokens += prompt_tokens;
        counts.completion_tokens += completion_tokens;
        counts.cost_usd += cost_usd;
        counts.seconds += seconds;
    }

    pub fn refused(&self, pipeline: Option<&str>, limit: &str) {
        *self
            .refused
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry((pipeline.unwrap_or("").to_string(), limit.to_string()))
            .or_default() += 1;
    }

    /// The metrics in Prometheus' text format.
    pub fn text(&self) -> String {
        type Value = fn(&Counts) -> String;

        let calls = self
            .calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let mut out = String::new();
        let families: [(&str, &str, Value); 5] = [
            (
                "mage_llm_calls_total",
                "LLM calls by pipeline, route and status (ok, or the provider's error).",
                |c| c.calls.to_string(),
            ),
            (
                "mage_llm_prompt_tokens_total",
                "Tokens sent to the providers.",
                |c| c.prompt_tokens.to_string(),
            ),
            (
                "mage_llm_completion_tokens_total",
                "Tokens the providers answered with.",
                |c| c.completion_tokens.to_string(),
            ),
            (
                "mage_llm_cost_usd_total",
                "Dollars spent, at the routes' prices.",
                |c| c.cost_usd.to_string(),
            ),
            (
                "mage_llm_call_seconds_total",
                "Time the calls took, fallbacks included.",
                |c| c.seconds.to_string(),
            ),
        ];
        for (name, help, value) in families {
            let _ = writeln!(out, "# HELP {name} {help}");
            let _ = writeln!(out, "# TYPE {name} counter");
            for ((pipeline, route, status), counts) in &calls {
                let _ = writeln!(
                    out,
                    "{name}{{pipeline=\"{}\",route=\"{}\",status=\"{}\"}} {}",
                    label(pipeline),
                    label(route),
                    label(status),
                    value(counts)
                );
            }
        }
        let _ = writeln!(
            out,
            "# HELP mage_llm_refused_total Calls refused by a budget (run_usd, pipeline_day_usd)."
        );
        let _ = writeln!(out, "# TYPE mage_llm_refused_total counter");
        for ((pipeline, limit), count) in self
            .refused
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
        {
            let _ = writeln!(
                out,
                "mage_llm_refused_total{{pipeline=\"{}\",limit=\"{}\"}} {count}",
                label(pipeline),
                label(limit)
            );
        }
        out
    }
}
