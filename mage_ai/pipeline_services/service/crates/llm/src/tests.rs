use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};

use super::*;

/// A provider that answers each request with the next (status, body) and keeps the requests
/// (path and JSON body).
struct Fake {
    url: String,
    seen: Arc<Mutex<Vec<(String, Value)>>>,
}

fn fake(answers: Vec<(u16, Value)>) -> Fake {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let kept = seen.clone();
    let answers = Arc::new(Mutex::new(VecDeque::from(answers)));
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut first = String::new();
            reader.read_line(&mut first).unwrap();
            let path = first.split_whitespace().nth(1).unwrap_or("").to_string();
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = v.trim().parse().unwrap();
                }
                if line == "\r\n" {
                    break;
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            kept.lock()
                .unwrap()
                .push((path, serde_json::from_slice(&body).unwrap_or(Value::Null)));
            let (status, answer) = answers
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or((500, json!({})));
            let text = answer.to_string();
            write!(
                stream,
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
                 Connection: close\r\n\r\n{text}",
                text.len()
            )
            .unwrap();
        }
    });
    Fake { url, seen }
}

fn openai_answer(text: &str) -> Value {
    json!({"id": "c1", "object": "chat.completion", "model": "x",
           "choices": [{"index": 0, "finish_reason": "stop",
                        "message": {"role": "assistant", "content": text}}],
           "usage": {"prompt_tokens": 1000, "completion_tokens": 500, "total_tokens": 1500}})
}

fn gateway(config: &Value) -> (Gateway, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let gateway = Gateway::open(Settings::parse(config).unwrap(), dir.path()).unwrap();
    (gateway, dir)
}

fn context(run: &str) -> Context {
    Context {
        run: Some(run.into()),
        pipeline: Some("orders".into()),
        block: Some("summarize".into()),
    }
}

#[test]
fn a_refusing_provider_falls_back_redacted_and_counted() {
    let first = fake(vec![(429, json!({"error": "slow down"}))]);
    let mut answer = openai_answer("Replied to <EMAIL_1>.");
    answer["usage"] = json!({"prompt_tokens": 2000, "completion_tokens": 100});
    let second = fake(vec![(200, answer)]);
    let (gateway, _dir) = gateway(&json!({
        "routes": {"fast": [
            {"provider": "openai", "base_url": first.url, "model": "gpt-x",
             "price": {"input_per_million": 1.0, "output_per_million": 2.0}},
            {"provider": "openai", "base_url": second.url, "model": "small-y",
             "price": {"input_per_million": 3.0, "output_per_million": 15.0}}]},
        "redact": ["email"]
    }));
    let (answer, answered) = gateway
        .chat(
            json!({"model": "fast", "messages": [
                {"role": "system", "content": "Be brief."},
                {"role": "user", "content": "Write to ana@shop.io"}]}),
            &context("r1"),
        )
        .unwrap();
    assert_eq!(
        answer["choices"][0]["message"]["content"],
        "Replied to ana@shop.io."
    );
    assert_eq!(answer["usage"]["prompt_tokens"], 2000);
    assert_eq!(answered.route, "openai:small-y");
    // 2000 in at $3 and 100 out at $15 a million.
    assert!((answered.cost_usd - 0.0075).abs() < 1e-9);
    // Neither provider saw the address; each got its own model name.
    for (provider, model) in [(&first, "gpt-x"), (&second, "small-y")] {
        let (path, sent) = provider.seen.lock().unwrap()[0].clone();
        assert_eq!(path, "/chat/completions");
        assert_eq!(sent["model"], model);
        assert_eq!(
            sent["messages"],
            json!([{"role": "system", "content": "Be brief."},
                   {"role": "user", "content": "Write to <EMAIL_1>"}])
        );
    }
    let usage = gateway.store().usage(Some("r1"), None).unwrap();
    assert_eq!(usage["calls"], 1);
    assert_eq!(usage["by_route"]["openai:small-y"]["prompt_tokens"], 2000);
}

#[test]
fn a_deterministic_request_is_answered_once_then_from_the_cache() {
    let provider = fake(vec![(200, openai_answer("forty-two"))]);
    let (gateway, _dir) = gateway(&json!({
        "routes": {"m": [{"provider": "openai", "base_url": provider.url, "model": "x",
                          "price": {"input_per_million": 1.0, "output_per_million": 1.0}}]},
        "cache": {"ttl_seconds": 3600}
    }));
    let ask =
        json!({"model": "m", "temperature": 0, "messages": [{"role": "user", "content": "?"}]});
    let (_, first) = gateway.chat(ask.clone(), &context("r1")).unwrap();
    let (again, second) = gateway.chat(ask.clone(), &context("r1")).unwrap();
    assert!(!first.cached && second.cached);
    assert_eq!(second.cost_usd, 0.0);
    assert_eq!(again["choices"][0]["message"]["content"], "forty-two");
    assert_eq!(provider.seen.lock().unwrap().len(), 1);
    // Not deterministic: asked of the provider (which has nothing more to say: 500).
    let warm =
        json!({"model": "m", "temperature": 0.7, "messages": [{"role": "user", "content": "?"}]});
    assert_eq!(gateway.chat(warm, &context("r1")).unwrap_err().status, 502);
    let usage = gateway.store().usage(Some("r1"), None).unwrap();
    assert_eq!(
        (usage["calls"].clone(), usage["cached"].clone()),
        (json!(2), json!(1))
    );
}

#[test]
fn a_run_past_its_limit_is_refused_and_says_why() {
    let provider = fake(vec![(200, openai_answer("a")), (200, openai_answer("b"))]);
    let (gateway, _dir) = gateway(&json!({
        "routes": {"m": [{"provider": "openai", "base_url": provider.url, "model": "x",
                          "price": {"input_per_million": 1000.0, "output_per_million": 0}}]},
        "limits": {"run_usd": 1.0}
    }));
    let ask = json!({"model": "m", "messages": [{"role": "user", "content": "hi"}]});
    gateway.chat(ask.clone(), &context("r1")).unwrap();
    let refused = gateway.chat(ask.clone(), &context("r1")).unwrap_err();
    assert_eq!(refused.status, 429);
    assert!(refused.message.contains("run_usd"), "{}", refused.message);
    // Another run has its own budget.
    gateway.chat(ask, &context("r2")).unwrap();
}

#[test]
fn a_wrong_request_is_not_tried_elsewhere_and_bad_ones_are_refused() {
    let first = fake(vec![(400, json!({"error": "bad"}))]);
    let second = fake(vec![(200, openai_answer("never"))]);
    let (gateway, _dir) = gateway(&json!({"routes": {"m": [
        {"provider": "openai", "base_url": first.url, "model": "x"},
        {"provider": "openai", "base_url": second.url, "model": "y"}]}}));
    let ask = json!({"model": "m", "messages": [{"role": "user", "content": "hi"}]});
    assert_eq!(gateway.chat(ask, &context("r")).unwrap_err().status, 400);
    assert!(second.seen.lock().unwrap().is_empty());
    let unknown = gateway
        .chat(json!({"model": "nope", "messages": []}), &context("r"))
        .unwrap_err();
    assert!(
        unknown.message.contains("its models are m"),
        "{}",
        unknown.message
    );
    let streamed = gateway
        .chat(
            json!({"model": "m", "stream": true, "messages": []}),
            &context("r"),
        )
        .unwrap_err();
    assert_eq!(streamed.status, 400);
}

#[test]
fn settings_say_what_is_wrong() {
    for (config, expected) in [
        (json!({}), "need routes"),
        (
            json!({"routes": {"m": [{"provider": "bedrock", "model": "x"}]}}),
            "most providers serve",
        ),
        (
            json!({"routes": {"m": [{"provider": "openai"}]}}),
            "needs model",
        ),
        (json!({"routes": {"m": []}}), "names no provider"),
        (
            json!({"routes": {"m": [{"provider": "openai", "model": "x"}]}, "redact": ["ssn"]}),
            "not email, phone",
        ),
    ] {
        let error = Settings::parse(&config).unwrap_err();
        assert!(error.contains(expected), "{error}");
    }
}

#[test]
fn a_refused_key_or_missing_model_is_the_route_s_and_the_next_answers() {
    let first = fake(vec![(401, json!({"error": "bad key"}))]);
    let second = fake(vec![(404, json!({"error": "no such model"}))]);
    let third = fake(vec![(200, openai_answer("here"))]);
    let (gateway, _dir) = gateway(&json!({"routes": {"m": [
        {"provider": "openai", "base_url": first.url, "model": "x"},
        {"provider": "openai", "base_url": second.url, "model": "y"},
        {"provider": "openai", "base_url": third.url, "model": "z"}]}}));
    let ask = json!({"model": "m", "messages": [{"role": "user", "content": "hi"}]});
    let (_, answered) = gateway.chat(ask, &context("r")).unwrap();
    assert_eq!(answered.route, "openai:z");
}

#[test]
fn the_cache_drops_expired_answers_when_it_keeps_one() {
    let dir = tempfile::tempdir().unwrap();
    let store = store::Store::open(&dir.path().join("llm.db")).unwrap();
    store.cache("old", "{}", 1_000, 0).unwrap();
    store.cache("older", "{}", 500, 0).unwrap();
    assert_eq!(store.cached_count().unwrap(), 2);
    // Answers before 900 are past their TTL.
    store.cache("new", "{}", 2_000, 900).unwrap();
    assert_eq!(store.cached_count().unwrap(), 2);
    assert_eq!(store.cached("older", 0).unwrap(), None);
    assert!(store.cached("old", 0).unwrap().is_some());
}

#[test]
fn metrics_count_calls_tokens_cost_and_refusals_per_pipeline_and_route() {
    let provider = fake(vec![(200, openai_answer("a")), (503, json!({}))]);
    let (gateway, _dir) = gateway(&json!({
        "routes": {"m": [{"provider": "openai", "base_url": provider.url, "model": "x",
                          "price": {"input_per_million": 1000.0, "output_per_million": 0}}]},
        "limits": {"run_usd": 1.0}
    }));
    let ask = json!({"model": "m", "messages": [{"role": "user", "content": "hi"}]});
    gateway.chat(ask.clone(), &context("r1")).unwrap();
    assert_eq!(
        gateway
            .chat(ask.clone(), &context("r1"))
            .unwrap_err()
            .status,
        429
    );
    assert_eq!(gateway.chat(ask, &context("r2")).unwrap_err().status, 502);
    let text = gateway.metrics();
    for line in [
        "mage_llm_calls_total{pipeline=\"orders\",route=\"openai:x\",status=\"ok\"} 1",
        "mage_llm_calls_total{pipeline=\"orders\",route=\"openai:x\",status=\"error 503\"} 1",
        "mage_llm_prompt_tokens_total{pipeline=\"orders\",route=\"openai:x\",status=\"ok\"} 1000",
        "mage_llm_cost_usd_total{pipeline=\"orders\",route=\"openai:x\",status=\"ok\"} 1",
        "mage_llm_refused_total{pipeline=\"orders\",limit=\"run_usd\"} 1",
        "# TYPE mage_llm_calls_total counter",
    ] {
        assert!(text.contains(line), "{line} not in\n{text}");
    }
}

/// Odd values for every place a value goes.
fn odd_values() -> Vec<Value> {
    vec![
        Value::Null,
        json!(0),
        json!(-1),
        json!(u64::MAX),
        json!(-1e308),
        json!(f64::MAX),
        json!(""),
        json!("x".repeat(5000)),
        json!("\u{0}<EMAIL_1>{{"),
        json!([]),
        json!([null, 1, "a"]),
        json!({}),
        json!({"a": {"b": [1]}}),
        json!(true),
    ]
}

#[test]
fn odd_settings_are_refused_or_taken_never_a_panic() {
    let route_keys = [
        "provider",
        "model",
        "base_url",
        "api_key_env",
        "price",
        "requests_per_minute",
        "timeout_seconds",
    ];
    let mut runs = 0;
    for key in route_keys {
        for value in odd_values() {
            let mut route = json!({"provider": "openai", "model": "x",
                                   "base_url": "http://127.0.0.1:9"});
            route[key] = value.clone();
            for config in [
                json!({"routes": {"m": [route.clone()]}}),
                json!({"routes": {"m": [route.clone()]}, "limits": value.clone()}),
                json!({"routes": {"m": [route.clone()]}, "cache": {"ttl_seconds": value}}),
                json!({"routes": {"m": [route.clone()]}, "redact": [value]}),
                json!({"routes": value}),
            ] {
                runs += 1;
                let parsed = std::panic::catch_unwind(|| Settings::parse(&config));
                assert!(parsed.is_ok(), "panicked on {config}");
            }
        }
    }
    assert!(runs > 400);
}

#[test]
fn odd_requests_get_an_answer_never_a_panic() {
    // A provider that answers anything with odd bodies: not JSON, no choices, wrong types.
    let mut answers = Vec::new();
    for _ in 0..40 {
        answers.push((
            200,
            json!({"choices": "none", "usage": {"prompt_tokens": -5}}),
        ));
        answers.push((200, json!([1, 2])));
        answers.push((200, json!({"choices": [{"message": {"content": 7}}]})));
    }
    let provider = fake(answers);
    let (gateway, _dir) = gateway(&json!({
        "routes": {"m": [{"provider": "openai", "base_url": provider.url, "model": "x"}]},
        "redact": ["email", "phone", "credit_card", "iban"],
        "cache": {"ttl_seconds": 60},
        "limits": {"run_usd": 1.0, "pipeline_day_usd": 1.0}
    }));
    let gateway = std::sync::Arc::new(gateway);
    let mut runs = 0;
    for field in [
        "model",
        "messages",
        "temperature",
        "stream",
        "cache",
        "max_tokens",
    ] {
        for value in odd_values() {
            let mut request = json!({"model": "m", "messages": [
                {"role": "user", "content": "Mail ana@shop.io, card 4111 1111 1111 1111"}]});
            request[field] = value.clone();
            let mut with_parts = request.clone();
            with_parts["messages"] = json!([{"role": value.clone(), "content": [value.clone(),
                {"type": "text", "text": value.clone()}]}]);
            for asked in [request, with_parts, value.clone()] {
                runs += 1;
                let gateway = gateway.clone();
                let answered = std::panic::catch_unwind(move || {
                    let _ = gateway.chat(asked, &context("r"));
                });
                assert!(answered.is_ok(), "panicked on {field} = {value}");
            }
        }
    }
    assert!(runs > 200);
    assert!(gateway.metrics().contains("mage_llm_calls_total"));
}
