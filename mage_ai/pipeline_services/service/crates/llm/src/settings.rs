//! The gateway's settings (the project's llm.yaml, as JSON): the routes of each model name,
//! spending limits, the cache and what to redact.

use std::collections::BTreeMap;

use serde_json::Value;

#[derive(Debug, Clone, PartialEq)]
pub enum Provider {
    /// The OpenAI chat completions API and those that speak it (Azure OpenAI, Ollama, vLLM,
    /// Groq, Together, Mistral).
    OpenAi,
}

#[derive(Debug, Clone)]
pub struct Route {
    pub provider: Provider,
    pub base_url: String,
    /// The environment variable that holds the key; the key is read at each call, so a
    /// rotated key needs no restart.
    pub api_key_env: Option<String>,
    pub model: String,
    pub input_per_million: f64,
    pub output_per_million: f64,
    pub requests_per_minute: Option<u32>,
    pub timeout_seconds: u64,
}

impl Route {
    /// How the route is named in usage and errors.
    pub fn label(&self) -> String {
        let provider = match self.provider {
            Provider::OpenAi => "openai",
        };
        format!("{provider}:{}", self.model)
    }

    pub fn cost(&self, prompt_tokens: u64, completion_tokens: u64) -> f64 {
        (prompt_tokens as f64 * self.input_per_million
            + completion_tokens as f64 * self.output_per_million)
            / 1_000_000.0
    }
}

#[derive(Debug, Clone)]
pub struct Pattern {
    pub name: String,
    pub regex: regex::Regex,
    /// Card numbers pass the Luhn check: other long digit runs are not cards.
    pub luhn: bool,
}

#[derive(Debug, Clone, Default)]
pub struct Settings {
    pub routes: BTreeMap<String, Vec<Route>>,
    pub run_usd: Option<f64>,
    pub pipeline_day_usd: Option<f64>,
    pub cache_ttl_seconds: Option<u64>,
    pub redact: Vec<Pattern>,
}

fn number(value: &Value, key: &str) -> Option<f64> {
    value.get(key).and_then(Value::as_f64)
}

fn builtin(name: &str) -> Option<Pattern> {
    let (pattern, luhn) = match name {
        "email" => (r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", false),
        "phone" => (r"\+?\d[\d ().-]{7,}\d", false),
        "credit_card" => (r"\b(?:\d[ -]?){12,18}\d\b", true),
        "iban" => (r"\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b", false),
        _ => return None,
    };
    Some(Pattern {
        name: name.to_string(),
        regex: regex::Regex::new(pattern).expect("a built-in pattern"),
        luhn,
    })
}

impl Settings {
    pub fn parse(config: &Value) -> Result<Settings, String> {
        let mut settings = Settings::default();
        let routes = config
            .get("routes")
            .and_then(Value::as_object)
            .ok_or("llm settings need routes: a model name and its providers, in order")?;
        for (name, list) in routes {
            let list = list
                .as_array()
                .ok_or_else(|| format!("routes.{name} is a list of providers"))?;
            let mut parsed = Vec::new();
            for (index, route) in list.iter().enumerate() {
                let at = format!("routes.{name}[{index}]");
                let provider = match route.get("provider").and_then(Value::as_str) {
                    Some("openai") => Provider::OpenAi,
                    other => {
                        return Err(format!(
                            "{at}.provider is openai (the chat completions API most providers serve), \
                             not {}",
                            other.unwrap_or("missing")
                        ));
                    }
                };
                let model = route
                    .get("model")
                    .and_then(Value::as_str)
                    .ok_or_else(|| format!("{at} needs model"))?
                    .to_string();
                let base_url = route.get("base_url").and_then(Value::as_str).map_or_else(
                    || match provider {
                        Provider::OpenAi => "https://api.openai.com/v1".into(),
                    },
                    |u| u.trim_end_matches('/').to_string(),
                );
                let price = route.get("price").cloned().unwrap_or(Value::Null);
                parsed.push(Route {
                    provider,
                    base_url,
                    api_key_env: route
                        .get("api_key_env")
                        .and_then(Value::as_str)
                        .map(String::from),
                    model,
                    input_per_million: number(&price, "input_per_million").unwrap_or(0.0),
                    output_per_million: number(&price, "output_per_million").unwrap_or(0.0),
                    requests_per_minute: route
                        .get("requests_per_minute")
                        .and_then(Value::as_u64)
                        .map(|n| u32::try_from(n.min(u64::from(u32::MAX))).unwrap_or(u32::MAX)),
                    timeout_seconds: route
                        .get("timeout_seconds")
                        .and_then(Value::as_u64)
                        .unwrap_or(120),
                });
            }
            if parsed.is_empty() {
                return Err(format!("routes.{name} names no provider"));
            }
            settings.routes.insert(name.clone(), parsed);
        }
        if let Some(limits) = config.get("limits") {
            settings.run_usd = number(limits, "run_usd");
            settings.pipeline_day_usd = number(limits, "pipeline_day_usd");
        }
        settings.cache_ttl_seconds = config
            .get("cache")
            .and_then(|c| c.get("ttl_seconds"))
            .and_then(Value::as_u64);
        for entry in config
            .get("redact")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let pattern = match entry {
                Value::String(name) => builtin(name).ok_or_else(|| {
                    format!(
                        "redact: {name} is not email, phone, credit_card or iban; give \
                         {{name, pattern}} for others"
                    )
                })?,
                Value::Object(custom) => {
                    let name = custom
                        .get("name")
                        .and_then(Value::as_str)
                        .ok_or("a redact pattern needs name")?;
                    let text = custom
                        .get("pattern")
                        .and_then(Value::as_str)
                        .ok_or_else(|| format!("redact {name} needs pattern"))?;
                    Pattern {
                        name: name.to_string(),
                        regex: regex::Regex::new(text)
                            .map_err(|e| format!("redact {name}: {e}"))?,
                        luhn: false,
                    }
                }
                _ => return Err("redact lists names or {name, pattern}".into()),
            };
            settings.redact.push(pattern);
        }
        Ok(settings)
    }
}
