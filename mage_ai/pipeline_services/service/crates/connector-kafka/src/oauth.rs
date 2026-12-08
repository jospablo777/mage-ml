//! SASL OAUTHBEARER sign-in as Mage's Kafka source and sink do it: an OAuth 2.0 client
//! credentials grant, a form POST of `grant_type`, `client_id`, `client_secret` and scope to
//! `oauth_token_url`, and the token kept until 60 seconds before it expires (`expires_in`,
//! 3600 seconds when the server leaves it out).
//!
//! Tokens are kept per process and settings, so the clients of one stream (its consumer,
//! producers, checks) ask the server once. A long-lived client's context answers librdkafka's
//! refreshes; every client gets its first token when it is made, before it asks a broker
//! anything ([`sign_in`]), since a refresh is only served while something polls the client.

use std::collections::HashMap;
use std::ffi::CString;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mage_stream_ports::ConnectorError;
use rdkafka::client::{Client, ClientContext, OAuthToken};
use serde_json::Value;

use crate::settings::text;

/// Python's `token_expiry_buffer`: a token this close to its end is fetched again.
const EXPIRY_BUFFER: Duration = Duration::from_secs(60);
/// Python's requests timeout for the token request.
const TOKEN_TIMEOUT: Duration = Duration::from_secs(10);

/// `sasl_config`'s OAuth settings, when its mechanism is OAUTHBEARER.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct OAuth {
    pub(crate) token_url: String,
    pub(crate) client_id: String,
    client_secret: String,
    pub(crate) scope: Option<String>,
}

struct Token {
    value: String,
    expires: SystemTime,
}

static TOKENS: LazyLock<Mutex<HashMap<OAuth, Arc<Token>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

impl OAuth {
    /// The OAuth settings of a Kafka source's or sink's settings; None for other sign-ins.
    pub(crate) fn from_config(config: &Value) -> Result<Option<Arc<OAuth>>, ConnectorError> {
        let Some(sasl) = config.get("sasl_config") else {
            return Ok(None);
        };
        if text(sasl, "mechanism").as_deref() != Some("OAUTHBEARER") {
            return Ok(None);
        }
        let need = |key: &str| {
            text(sasl, key).ok_or_else(|| {
                ConnectorError::fatal(format!(
                    "Kafka: {key} is required in sasl_config for OAUTHBEARER mechanism."
                ))
            })
        };
        Ok(Some(Arc::new(OAuth {
            token_url: need("oauth_token_url")?,
            client_id: need("oauth_client_id")?,
            client_secret: need("oauth_client_secret")?,
            scope: text(sasl, "oauth_scope"),
        })))
    }

    /// A token valid for at least the next minute: the one kept, or a new one.
    fn token(&self) -> Result<Arc<Token>, String> {
        if let Some(token) = TOKENS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(self)
            && SystemTime::now() + EXPIRY_BUFFER < token.expires
        {
            return Ok(token.clone());
        }
        let token = Arc::new(self.fetch()?);
        TOKENS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(self.clone(), token.clone());
        Ok(token)
    }

    fn fetch(&self) -> Result<Token, String> {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(TOKEN_TIMEOUT))
            .build()
            .into();
        let mut form = vec![
            ("grant_type", "client_credentials"),
            ("client_id", self.client_id.as_str()),
            ("client_secret", self.client_secret.as_str()),
        ];
        if let Some(scope) = &self.scope {
            form.push(("scope", scope.as_str()));
        }
        let mut response = agent
            .post(&self.token_url)
            .send_form(form)
            .map_err(|e| format!("Failed to fetch OAuth token from {}: {e}", self.token_url))?;
        let body: Value = response
            .body_mut()
            .read_json()
            .map_err(|e| format!("Invalid token response format: {e}"))?;
        let value = body["access_token"]
            .as_str()
            .ok_or("Invalid token response format: missing 'access_token' field")?;
        let seconds = match &body["expires_in"] {
            Value::Null => 3600.0,
            // Some servers send it as text.
            Value::String(text) => text.trim().parse::<f64>().unwrap_or(3600.0),
            other => other.as_f64().unwrap_or(3600.0),
        };
        Ok(Token {
            value: value.to_string(),
            expires: SystemTime::now() + Duration::from_secs_f64(seconds.max(0.0)),
        })
    }

    /// The token as librdkafka takes it: its principal is the client id (librdkafka needs
    /// one; the broker reads its own from the token).
    pub(crate) fn oauth_token(&self) -> Result<OAuthToken, String> {
        let token = self.token()?;
        Ok(OAuthToken {
            token: token.value.clone(),
            principal_name: self.client_id.clone(),
            lifetime_ms: token
                .expires
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX)),
        })
    }
}

/// Answers librdkafka's token refreshes for a context that has OAuth settings.
pub(crate) fn refresh(oauth: Option<&OAuth>) -> Result<OAuthToken, Box<dyn std::error::Error>> {
    match oauth {
        Some(oauth) => oauth.oauth_token().map_err(Into::into),
        None => Err("sasl_config has no OAuth settings".into()),
    }
}

/// Gives a new client its first token, so that it can reach a broker before anything polls
/// it. Nothing for clients without OAuth settings.
pub(crate) fn sign_in<C: ClientContext>(
    client: &Client<C>,
    oauth: Option<&OAuth>,
) -> Result<(), ConnectorError> {
    let Some(oauth) = oauth else {
        return Ok(());
    };
    let token = oauth
        .oauth_token()
        .map_err(|e| ConnectorError::retryable(format!("Kafka: {e}")))?;
    let value = CString::new(token.token)
        .map_err(|_| ConnectorError::fatal("Kafka: the OAuth token has a NUL byte."))?;
    let principal = CString::new(token.principal_name)
        .map_err(|_| ConnectorError::fatal("Kafka: oauth_client_id has a NUL byte."))?;
    let mut error = [0 as std::os::raw::c_char; 512];
    // SAFETY: the client handle is alive for this call; the strings and the error buffer
    // outlive it, and librdkafka copies what it keeps.
    let code = unsafe {
        rdkafka::bindings::rd_kafka_oauthbearer_set_token(
            client.native_ptr(),
            value.as_ptr(),
            token.lifetime_ms,
            principal.as_ptr(),
            std::ptr::null_mut(),
            0,
            error.as_mut_ptr(),
            error.len(),
        )
    };
    if code == rdkafka::bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
        return Ok(());
    }
    // SAFETY: librdkafka writes a NUL-terminated message into the buffer.
    let message = unsafe { std::ffi::CStr::from_ptr(error.as_ptr()) };
    Err(ConnectorError::fatal(format!(
        "Kafka: the OAuth token was refused: {}",
        message.to_string_lossy()
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;

    /// A token endpoint that answers each request with `answer` and keeps the bodies.
    fn token_server(answer: &'static str) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/token", listener.local_addr().unwrap());
        let bodies = Arc::new(Mutex::new(Vec::new()));
        let kept = bodies.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                    if line == "\r\n" {
                        break;
                    }
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                kept.lock().unwrap().push(String::from_utf8(body).unwrap());
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
                     Connection: close\r\n\r\n{answer}",
                    answer.len()
                )
                .unwrap();
            }
        });
        (url, bodies)
    }

    fn settings(url: &str, scope: Option<&str>) -> Value {
        let mut sasl = serde_json::json!({"mechanism": "OAUTHBEARER", "oauth_token_url": url,
            "oauth_client_id": "mage", "oauth_client_secret": "s3cret"});
        if let Some(scope) = scope {
            sasl["oauth_scope"] = scope.into();
        }
        serde_json::json!({"bootstrap_server": "kafka:9092", "sasl_config": sasl})
    }

    #[test]
    fn the_grant_is_pythons_and_the_token_is_kept() {
        let (url, bodies) = token_server(r#"{"access_token": "abc", "expires_in": 300}"#);
        let oauth = OAuth::from_config(&settings(&url, Some("kafka")))
            .unwrap()
            .unwrap();
        let token = oauth.oauth_token().unwrap();
        assert_eq!(token.token, "abc");
        assert_eq!(token.principal_name, "mage");
        let now = i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap_or(i64::MAX);
        assert!((token.lifetime_ms - now - 300_000).abs() < 5_000);
        // A second client of the same settings gets the kept token.
        assert_eq!(oauth.oauth_token().unwrap().token, "abc");
        assert_eq!(
            *bodies.lock().unwrap(),
            ["grant_type=client_credentials&client_id=mage&client_secret=s3cret&scope=kafka"]
        );
    }

    #[test]
    fn a_token_near_its_end_is_fetched_again() {
        let (url, bodies) = token_server(r#"{"access_token": "short", "expires_in": 30}"#);
        let oauth = OAuth::from_config(&settings(&url, None)).unwrap().unwrap();
        oauth.oauth_token().unwrap();
        oauth.oauth_token().unwrap();
        assert_eq!(bodies.lock().unwrap().len(), 2);
        assert_eq!(
            bodies.lock().unwrap()[0],
            "grant_type=client_credentials&client_id=mage&client_secret=s3cret"
        );
    }

    #[test]
    fn missing_settings_and_bad_answers_say_why() {
        let mut config = settings("http://127.0.0.1:1/token", None);
        config["sasl_config"]
            .as_object_mut()
            .unwrap()
            .remove("oauth_client_secret");
        let error = OAuth::from_config(&config).err().unwrap();
        assert_eq!(
            error.message,
            "Kafka: oauth_client_secret is required in sasl_config for OAUTHBEARER mechanism."
        );
        let plain = serde_json::json!({"sasl_config": {"mechanism": "PLAIN"}});
        assert!(OAuth::from_config(&plain).unwrap().is_none());

        let (url, _) = token_server(r#"{"token": "x"}"#);
        let oauth = OAuth::from_config(&settings(&url, Some("other")))
            .unwrap()
            .unwrap();
        assert_eq!(
            oauth.oauth_token().err().unwrap(),
            "Invalid token response format: missing 'access_token' field"
        );
    }
}
