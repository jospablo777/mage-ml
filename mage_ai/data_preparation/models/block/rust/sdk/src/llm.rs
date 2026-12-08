//! LLM calls from Rust blocks through the project's LLM gateway (feature `llm`), as
//! `mage_ai.llm` makes them from Python: routes and fallbacks, redaction, a cache, spending
//! limits, and each call counted for the run, pipeline and block.
//!
//! ```ignore
//! use mage::llm::Llm;
//!
//! fn transform(reviews: DataFrame, ctx: BlockContext) -> Result<DataFrame> {
//!     let llm = Llm::from_env()?.for_block(&ctx);
//!     let summary = llm.chat("fast", &[("user", "Summarize: ...")])?;
//!     ...
//! }
//! ```
//!
//! The gateway's address and token come from `MAGE_LLM_URL` and `MAGE_LLM_TOKEN`, which MageML
//! sets for block runs when the project has llm.yaml.

use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use serde_json::{Value, json};

use crate::context::BlockContext;

/// Waits after a refused connection: the gateway restarts in about a second. A request the
/// gateway took is never sent twice (it may have cost).
const CONNECT_WAITS_MS: [u64; 5] = [200, 500, 1000, 2000, 4000];

pub struct Llm {
    url: String,
    token: Option<String>,
    run: Option<String>,
    pipeline: Option<String>,
    block: Option<String>,
    agent: ureq::Agent,
}

/// A refusal by the gateway or a provider: `status` is the HTTP status (429 past a limit).
#[derive(Debug)]
pub struct LlmError {
    pub status: u16,
    pub message: String,
}

impl std::fmt::Display for LlmError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LLM gateway answered {}: {}", self.status, self.message)
    }
}

impl std::error::Error for LlmError {}

impl Llm {
    /// The gateway at url, such as <http://127.0.0.1:7811>.
    pub fn new(url: impl Into<String>) -> Self {
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(600)))
            .http_status_as_error(false)
            .build()
            .into();
        Self {
            url: url.into().trim_end_matches('/').to_string(),
            token: None,
            run: None,
            pipeline: None,
            block: None,
            agent,
        }
    }

    /// The gateway of `MAGE_LLM_URL`, with `MAGE_LLM_TOKEN`.
    pub fn from_env() -> Result<Self> {
        let url = std::env::var("MAGE_LLM_URL")
            .ok()
            .filter(|url| !url.is_empty())
            .ok_or_else(|| {
                anyhow!(
                    "MAGE_LLM_URL is not set: the project has no LLM gateway. Add llm.yaml to \
                     the project (see the LLM gateway docs)."
                )
            })?;
        let mut llm = Self::new(url);
        llm.token = std::env::var("MAGE_LLM_TOKEN")
            .ok()
            .filter(|t| !t.is_empty());
        Ok(llm)
    }

    #[must_use]
    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Counts the calls for the block's run (its execution partition), pipeline and block.
    #[must_use]
    pub fn for_block(mut self, ctx: &BlockContext) -> Self {
        self.run.clone_from(&ctx.execution_partition);
        self.pipeline.clone_from(&ctx.pipeline_uuid);
        self.block = Some(ctx.block_uuid.clone());
        self
    }

    fn headers<B>(&self, mut request: ureq::RequestBuilder<B>) -> ureq::RequestBuilder<B> {
        if let Some(token) = &self.token {
            request = request.header("Authorization", &format!("Bearer {token}"));
        }
        for (name, value) in [
            ("x-mage-run", &self.run),
            ("x-mage-pipeline", &self.pipeline),
            ("x-mage-block", &self.block),
        ] {
            if let Some(value) = value {
                request = request.header(name, value);
            }
        }
        request
    }

    /// A POST with `body`, or a GET without one.
    fn send(&self, path: &str, body: Option<&Value>) -> Result<Value> {
        let url = format!("{}{path}", self.url);
        let mut waits = CONNECT_WAITS_MS.iter();
        loop {
            let sent = match body {
                Some(body) => self.headers(self.agent.post(&url)).send_json(body),
                None => self.headers(self.agent.get(&url)).call(),
            };
            let mut response = match sent {
                Ok(response) => response,
                Err(ureq::Error::Io(error))
                    if error.kind() == std::io::ErrorKind::ConnectionRefused =>
                {
                    match waits.next() {
                        Some(wait) => {
                            std::thread::sleep(Duration::from_millis(*wait));
                            continue;
                        }
                        None => bail!("The LLM gateway at {} did not answer: {error}", self.url),
                    }
                }
                Err(error) => bail!("The LLM gateway at {} did not answer: {error}", self.url),
            };
            let status = response.status().as_u16();
            let text = response.body_mut().read_to_string()?;
            let value: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
            if status >= 400 {
                let message = value["error"]["message"]
                    .as_str()
                    .map(String::from)
                    .unwrap_or(text);
                return Err(LlmError { status, message }.into());
            }
            return Ok(value);
        }
    }

    /// The gateway's whole answer, in OpenAI's chat completion form. `request` holds the
    /// messages and any provider parameters (temperature, `max_tokens`...); its model is set.
    pub fn complete(&self, model: &str, mut request: Value) -> Result<Value> {
        if !request.is_object() {
            bail!("An LLM request is a JSON object with messages.");
        }
        request["model"] = Value::String(model.to_string());
        self.send("/v1/chat/completions", Some(&request))
    }

    /// The answer's text to messages given as (role, content).
    pub fn chat(&self, model: &str, messages: &[(&str, &str)]) -> Result<String> {
        let messages: Vec<Value> = messages
            .iter()
            .map(|(role, content)| json!({"role": role, "content": content}))
            .collect();
        let answer = self.complete(model, json!({ "messages": messages }))?;
        answer["choices"][0]["message"]["content"]
            .as_str()
            .map(String::from)
            .ok_or_else(|| anyhow!("The LLM answer has no text: {answer}"))
    }

    /// Calls, tokens and cost of this block's run, in all and per route.
    pub fn usage(&self) -> Result<Value> {
        let path = match &self.run {
            Some(run) => format!("/v1/llm/usage?run={}", encode(run)),
            None => "/v1/llm/usage".to_string(),
        };
        self.send(&path, None)
    }
}

/// Percent-encodes a query value.
fn encode(value: &str) -> String {
    value
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    use super::*;

    /// A gateway that answers once with (status, body) and keeps the request's head and body.
    fn gateway(status: u16, answer: Value) -> (String, Arc<Mutex<(String, Value)>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new((String::new(), Value::Null)));
        let kept = seen.clone();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let (mut head, mut length) = (String::new(), 0);
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = v.trim().parse().unwrap();
                }
                if line == "\r\n" {
                    break;
                }
                head.push_str(&line);
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            *kept.lock().unwrap() = (head, serde_json::from_slice(&body).unwrap_or(Value::Null));
            let text = answer.to_string();
            write!(
                stream,
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
                 Connection: close\r\n\r\n{text}",
                text.len()
            )
            .unwrap();
        });
        (url, seen)
    }

    fn context() -> BlockContext {
        BlockContext {
            block_uuid: "summarize".into(),
            block_type: "transformer".into(),
            pipeline_uuid: Some("reviews".into()),
            execution_partition: Some("3/20261204T070000".into()),
            variables: crate::context::Vars(serde_json::Map::default()),
            scratch_dir: std::env::temp_dir(),
            block_sha256: None,
            traceparent: None,
            checkpoint: crate::checkpoint::Checkpoint::default(),
        }
    }

    #[test]
    fn a_call_carries_the_token_and_the_block_s_run() {
        let (url, seen) = gateway(
            200,
            json!({"choices": [{"message": {"role": "assistant", "content": "Short."}}]}),
        );
        let llm = Llm::new(url).token("secret").for_block(&context());
        assert_eq!(
            llm.chat("fast", &[("user", "Summarize")]).unwrap(),
            "Short."
        );
        let (head, body) = seen.lock().unwrap().clone();
        let head = head.to_ascii_lowercase();
        assert!(head.starts_with("post /v1/chat/completions"), "{head}");
        for line in [
            "authorization: bearer secret",
            "x-mage-run: 3/20261204t070000",
            "x-mage-pipeline: reviews",
            "x-mage-block: summarize",
        ] {
            assert!(head.contains(line), "{line} not in {head}");
        }
        assert_eq!(body["model"], "fast");
        assert_eq!(body["messages"][0]["content"], "Summarize");
    }

    #[test]
    fn a_refusal_says_why_with_its_status() {
        let (url, _) = gateway(
            429,
            json!({"error": {"message": "Run 3 spent $2.0100, its limit (run_usd) is $2."}}),
        );
        let error = Llm::new(url).chat("fast", &[("user", "hi")]).unwrap_err();
        let refused = error.downcast_ref::<LlmError>().unwrap();
        assert_eq!(refused.status, 429);
        assert!(refused.message.contains("run_usd"), "{}", refused.message);
    }

    #[test]
    fn usage_asks_for_the_block_s_run() {
        let (url, seen) = gateway(200, json!({"calls": 2}));
        let usage = Llm::new(url).for_block(&context()).usage().unwrap();
        assert_eq!(usage["calls"], 2);
        assert!(
            seen.lock()
                .unwrap()
                .0
                .starts_with("GET /v1/llm/usage?run=3%2F20261204T070000 "),
        );
    }

    #[test]
    fn a_gateway_that_is_gone_is_named() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let started = std::time::Instant::now();
        let error = Llm::new(url.clone())
            .chat("fast", &[("user", "hi")])
            .unwrap_err();
        assert!(error.to_string().contains(&url), "{error}");
        // It waited for a restart before giving up.
        assert!(started.elapsed() >= Duration::from_millis(7000));
    }
}
