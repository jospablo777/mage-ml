//! Trino for Mage's data integration pipelines: a client of Trino's HTTP statement protocol
//! ([`Client`]) and the Trino Singer destination ([`singer_destination`]).

pub mod singer_destination;

#[cfg(test)]
mod tests;

use std::time::Duration;

use mage_singer::SingerError;
use serde_json::Value;

/// How long one request may take; a statement runs as long as it needs, by polling.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(300);

/// A Trino server, its user, catalog and schema.
pub struct Client {
    agent: ureq::Agent,
    base: String,
    user: String,
    catalog: String,
    schema: String,
    password: Option<String>,
}

impl Client {
    /// `https` when a password is given, as the Python client chose it; `verify` checks the
    /// server's certificate.
    pub fn new(
        host: &str,
        port: u16,
        user: &str,
        password: Option<String>,
        catalog: &str,
        schema: &str,
        verify: bool,
    ) -> Client {
        let scheme = if password.is_some() { "https" } else { "http" };
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(REQUEST_TIMEOUT))
            .http_status_as_error(false)
            .tls_config(
                ureq::tls::TlsConfig::builder()
                    .disable_verification(!verify)
                    .build(),
            )
            .build()
            .into();
        let host = host
            .trim_start_matches("http://")
            .trim_start_matches("https://");
        Client {
            agent,
            base: format!("{scheme}://{host}:{port}"),
            user: user.to_string(),
            catalog: catalog.to_string(),
            schema: schema.to_string(),
            password,
        }
    }

    fn auth(&self) -> Option<String> {
        use base64::Engine;
        self.password.as_ref().map(|password| {
            format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD
                    .encode(format!("{}:{password}", self.user))
            )
        })
    }

    /// Runs one statement to its end; its rows.
    pub fn execute(&self, sql: &str) -> Result<Vec<Vec<Value>>, SingerError> {
        let mut request = self
            .agent
            .post(&format!("{}/v1/statement", self.base))
            .header("X-Trino-User", &self.user)
            .header("X-Trino-Catalog", &self.catalog)
            .header("X-Trino-Schema", &self.schema)
            .header("X-Trino-Source", "mage-service");
        if let Some(auth) = self.auth() {
            request = request.header("Authorization", &auth);
        }
        let mut answer = self.answer(request.send(sql), sql)?;
        let mut rows = Vec::new();
        let mut waits = 0u32;
        loop {
            if let Some(error) = answer.get("error") {
                let message = error
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("failed");
                let name = error
                    .get("errorName")
                    .and_then(Value::as_str)
                    .unwrap_or("ERROR");
                return Err(SingerError::Invalid(format!(
                    "Trino: {name}: {message} (in: {})",
                    sql.chars().take(300).collect::<String>()
                )));
            }
            if let Some(Value::Array(data)) = answer.get("data") {
                for row in data {
                    if let Value::Array(values) = row {
                        rows.push(values.clone());
                    }
                }
            }
            let Some(next) = answer
                .get("nextUri")
                .and_then(Value::as_str)
                .map(str::to_string)
            else {
                return Ok(rows);
            };
            // A statement still queued or running: its next page, after a short wait.
            if answer.get("data").is_none() {
                waits = (waits + 1).min(20);
                std::thread::sleep(Duration::from_millis(u64::from(waits) * 10));
            }
            let mut request = self.agent.get(&next).header("X-Trino-User", &self.user);
            if let Some(auth) = self.auth() {
                request = request.header("Authorization", &auth);
            }
            answer = self.answer(request.call(), sql)?;
        }
    }

    fn answer(
        &self,
        response: Result<ureq::http::Response<ureq::Body>, ureq::Error>,
        sql: &str,
    ) -> Result<Value, SingerError> {
        let mut response =
            response.map_err(|e| SingerError::Retryable(format!("Trino at {}: {e}", self.base)))?;
        let status = response.status().as_u16();
        let text = response
            .body_mut()
            .with_config()
            .limit(256 << 20)
            .read_to_string()
            .map_err(|e| SingerError::Retryable(format!("Trino at {}: {e}", self.base)))?;
        match status {
            200 => serde_json::from_str(&text)
                .map_err(|e| SingerError::Invalid(format!("Trino answered what is not JSON: {e}"))),
            502..=504 => Err(SingerError::Retryable(format!(
                "Trino at {} answered {status}",
                self.base
            ))),
            _ => Err(SingerError::Invalid(format!(
                "Trino answered {status}: {} (in: {})",
                text.chars().take(300).collect::<String>(),
                sql.chars().take(200).collect::<String>()
            ))),
        }
    }
}
