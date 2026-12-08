//! AWS for Mage's connectors without the AWS SDK: calls to services that speak AWS's JSON
//! protocol ([`JsonApi`]: DynamoDB, and the shape Kinesis and SQS use), signed with SigV4
//! by `object_store`'s signer; credentials from settings, an assumed role
//! ([`assume_role::AssumedRole`]) or the environment's chain; regions and endpoints found
//! as boto3 finds them.

pub mod assume_role;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use object_store::aws::{AmazonS3Builder, AwsAuthorizer, AwsCredential};
use object_store::client::{
    CredentialProvider, HttpClient, HttpConnector, HttpRequestBody, ReqwestConnector,
};
use object_store::{ClientOptions, StaticCredentialProvider};

pub type Provider = Arc<dyn CredentialProvider<Credential = AwsCredential>>;

/// A setting or environment variable with text in it.
fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

/// The endpoint boto3 uses for a service: the settings', else `AWS_ENDPOINT_URL_<SERVICE>`
/// (`AWS_ENDPOINT_URL_DYNAMODB`), else `AWS_ENDPOINT_URL`; None for AWS's own.
pub fn endpoint(setting: Option<String>, service_variable: &str) -> Option<String> {
    setting
        .filter(|e| !e.trim().is_empty())
        .or_else(|| env(&format!("AWS_ENDPOINT_URL_{service_variable}")))
        .or_else(|| env("AWS_ENDPOINT_URL"))
        .map(|e| e.trim_end_matches('/').to_string())
}

/// Where the keys come from.
pub enum Credentials {
    /// Keys given in the settings.
    Keys {
        key_id: String,
        secret_key: String,
        token: Option<String>,
    },
    /// A role assumed through STS with the environment's credentials.
    Role {
        arn: String,
        session_name: String,
        external_id: Option<String>,
    },
    /// The environment's chain: `AWS_*` variables, web identity, the ECS and instance roles.
    Environment,
}

/// The provider of `credentials` in `region`.
pub fn provider(credentials: Credentials, region: &str) -> Result<Provider, String> {
    Ok(match credentials {
        Credentials::Keys {
            key_id,
            secret_key,
            token,
        } => Arc::new(StaticCredentialProvider::new(AwsCredential {
            key_id,
            secret_key,
            token,
        })),
        Credentials::Role {
            arn,
            session_name,
            external_id,
        } => Arc::new(
            assume_role::AssumedRole::new(&arn, &session_name, region)?
                .with_external_id(external_id),
        ),
        Credentials::Environment => {
            // The store is never used: it resolves the chain as the S3 connectors do.
            AmazonS3Builder::from_env()
                .with_bucket_name("mage-credentials")
                .with_region(region)
                .build()
                .map_err(|e| format!("the environment's AWS credentials: {e}"))?
                .credentials()
                .clone()
        }
    })
}

/// A service speaking AWS's JSON protocol: a POST of the action's JSON to the endpoint,
/// named in `X-Amz-Target`.
#[derive(Debug, Clone, Copy)]
pub struct Protocol {
    /// The service's name in messages (`DynamoDB`).
    pub name: &'static str,
    /// Its signing name (`dynamodb`), also the first part of its host.
    pub signing_name: &'static str,
    /// The prefix of `X-Amz-Target` (`DynamoDB_20120810`).
    pub target: &'static str,
    /// The protocol's version (`1.0`).
    pub json_version: &'static str,
    /// Error types worth trying again (throttling, capacity, the service's own failures),
    /// besides any 5xx and 429.
    pub retryable: &'static [&'static str],
}

/// An error answer or a failed call.
#[derive(Debug, Clone)]
pub struct CallError {
    pub message: String,
    /// The error's type without its namespace (`ProvisionedThroughputExceededException`).
    pub kind: String,
    /// HTTP status; 0 when no answer came.
    pub status: u16,
    /// Whether the same call can succeed when tried again.
    pub retryable: bool,
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

/// The error an answer that is not 2xx gives.
pub fn answer_error(protocol: &Protocol, action: &str, status: u16, body: &[u8]) -> CallError {
    let name = protocol.name;
    let text = String::from_utf8_lossy(body);
    // `{"__type": "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException", "message"}`
    let field = |key: &str| -> Option<String> {
        let at = text.find(&format!("\"{key}\""))?;
        let rest = &text[at + key.len() + 2..];
        let rest = rest.trim_start().strip_prefix(':')?.trim_start();
        let rest = rest.strip_prefix('"')?;
        let mut value = String::new();
        let mut chars = rest.chars();
        while let Some(c) = chars.next() {
            match c {
                '"' => return Some(value),
                '\\' => {
                    if let Some(next) = chars.next() {
                        value.push(next);
                    }
                }
                c => value.push(c),
            }
        }
        None
    };
    let kind = field("__type")
        .unwrap_or_default()
        .rsplit('#')
        .next()
        .unwrap_or("")
        .to_string();
    let message = field("message")
        .or_else(|| field("Message"))
        .unwrap_or_else(|| text.chars().take(500).collect());
    let retryable = status >= 500 || status == 429 || protocol.retryable.contains(&kind.as_str());
    CallError {
        message: format!("{name} {action}: {kind} {message} (HTTP {status})").replace("  ", " "),
        kind,
        status,
        retryable,
    }
}

/// A client of one JSON protocol service.
pub struct JsonApi {
    protocol: Protocol,
    endpoint: String,
    region: String,
    http: HttpClient,
    credentials: Provider,
}

impl JsonApi {
    /// `endpoint` None: AWS's own in `region`.
    pub fn new(
        protocol: Protocol,
        endpoint: Option<String>,
        region: &str,
        credentials: Provider,
        timeout: Duration,
    ) -> Result<JsonApi, String> {
        let endpoint = endpoint
            .unwrap_or_else(|| format!("https://{}.{region}.amazonaws.com", protocol.signing_name));
        let options = ClientOptions::new()
            .with_timeout(timeout)
            .with_connect_timeout(Duration::from_secs(10))
            .with_allow_http(endpoint.starts_with("http://"));
        let http = ReqwestConnector::default()
            .connect(&options)
            .map_err(|e| format!("{} client: {e}", protocol.name))?;
        Ok(JsonApi {
            protocol,
            endpoint,
            region: region.to_string(),
            http,
            credentials,
        })
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Calls `action` with the JSON `body`; the answer's JSON text.
    pub async fn call(&self, action: &str, body: Vec<u8>) -> Result<Bytes, CallError> {
        let name = self.protocol.name;
        let failed = |message: String, retryable: bool| CallError {
            message: format!("{name} {action}: {message}"),
            kind: String::new(),
            status: 0,
            retryable,
        };
        let credential = self
            .credentials
            .get_credential()
            .await
            .map_err(|e| failed(format!("credentials: {e}"), true))?;
        let mut request = http::Request::builder()
            .method("POST")
            .uri(&self.endpoint)
            .header(
                "content-type",
                format!("application/x-amz-json-{}", self.protocol.json_version),
            )
            .header("x-amz-target", format!("{}.{action}", self.protocol.target))
            .body(HttpRequestBody::from(body))
            .map_err(|e| failed(e.to_string(), false))?;
        AwsAuthorizer::new(&credential, self.protocol.signing_name, &self.region)
            .try_authorize(&mut request, None)
            .map_err(|e| failed(format!("signing: {e}"), false))?;
        let response = self
            .http
            .execute(request)
            .await
            .map_err(|e| failed(e.to_string(), true))?;
        let status = response.status();
        let bytes = response
            .into_body()
            .bytes()
            .await
            .map_err(|e| failed(e.to_string(), true))?;
        if status.is_success() {
            return Ok(bytes);
        }
        Err(answer_error(
            &self.protocol,
            action,
            status.as_u16(),
            &bytes,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DYNAMODB: Protocol = Protocol {
        name: "DynamoDB",
        signing_name: "dynamodb",
        target: "DynamoDB_20120810",
        json_version: "1.0",
        retryable: &["ProvisionedThroughputExceededException"],
    };

    #[test]
    fn errors_say_their_type_and_whether_to_try_again() {
        let throttled = answer_error(
            &DYNAMODB,
            "Scan",
            400,
            br#"{"__type":"com.amazonaws.dynamodb.v20120810#ProvisionedThroughputExceededException","message":"Rate of requests exceeds the \"allowed\" throughput"}"#,
        );
        assert!(throttled.retryable);
        assert_eq!(throttled.kind, "ProvisionedThroughputExceededException");
        assert_eq!(
            throttled.message,
            "DynamoDB Scan: ProvisionedThroughputExceededException Rate of requests exceeds \
             the \"allowed\" throughput (HTTP 400)"
        );
        let missing = answer_error(
            &DYNAMODB,
            "DescribeTable",
            400,
            br#"{"__type":"com.amazonaws.dynamodb.v20120810#ResourceNotFoundException","Message":"Requested resource not found"}"#,
        );
        assert!(!missing.retryable);
        assert!(missing.message.contains("Requested resource not found"));
        assert!(answer_error(&DYNAMODB, "Scan", 503, b"busy").retryable);
    }

    #[test]
    fn endpoints_are_found_as_boto3_finds_them() {
        assert_eq!(
            endpoint(Some("http://local:8000/".into()), "DYNAMODB"),
            Some("http://local:8000".into())
        );
        assert_eq!(endpoint(Some(" ".into()), "MAGE_NO_SUCH_SERVICE_XYZ"), None);
    }
}
