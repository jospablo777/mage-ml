//! Credentials of an assumed IAM role (a connector's `role_arn` without keys): STS
//! `AssumeRole` signed with the environment's credentials (instance profile, `AWS_*`
//! variables, web identity), as boto3's `sts.assume_role` is in the Python programs. The
//! role's keys are kept and asked for again five minutes before they expire, where the
//! Python programs kept them for the whole run (an hour by default) and failed after.
//!
//! The endpoint is `AWS_ENDPOINT_URL_STS` when set (as boto3 reads it), else the region's.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use object_store::ClientOptions;
use object_store::aws::{AmazonS3Builder, AwsAuthorizer, AwsCredential};
use object_store::client::{
    CredentialProvider, HttpClient, HttpConnector, HttpRequestBody, ReqwestConnector,
};
use tokio::sync::Mutex;

/// Asked for again this long before they expire.
const EARLY: Duration = Duration::from_secs(300);

#[derive(Debug)]
pub struct AssumedRole {
    role_arn: String,
    session_name: String,
    /// The `sts:ExternalId` a role's trust policy may ask for.
    external_id: Option<String>,
    endpoint: String,
    region: String,
    http: HttpClient,
    source: Arc<dyn CredentialProvider<Credential = AwsCredential>>,
    current: Mutex<Option<(Arc<AwsCredential>, SystemTime)>>,
}

fn failure(message: String) -> object_store::Error {
    object_store::Error::Generic {
        store: "AWS",
        source: message.into(),
    }
}

/// The text of `<tag>...</tag>` in an STS answer (its values hold no markup).
fn element<'a>(xml: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = start + xml[start..].find(&format!("</{tag}>"))?;
    Some(xml[start..end].trim())
}

/// An ISO 8601 UTC time as STS writes it (2026-12-03T05:00:00Z).
fn expiration(text: &str) -> Option<SystemTime> {
    let time = chrono::DateTime::parse_from_rfc3339(text).ok()?;
    let seconds = u64::try_from(time.timestamp()).ok()?;
    Some(SystemTime::UNIX_EPOCH + Duration::from_secs(seconds))
}

/// Percent-encoding for a form value.
fn form(value: &str) -> String {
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

impl AssumedRole {
    pub fn new(role_arn: &str, session_name: &str, region: &str) -> Result<AssumedRole, String> {
        let endpoint = std::env::var("AWS_ENDPOINT_URL_STS")
            .ok()
            .filter(|e| !e.trim().is_empty())
            .unwrap_or_else(|| format!("https://sts.{region}.amazonaws.com"));
        let source = AmazonS3Builder::from_env()
            .with_bucket_name("mage-credentials")
            .with_region(region)
            .build()
            .map_err(|e| format!("role_arn: the environment's credentials: {e}"))?
            .credentials()
            .clone();
        let options = ClientOptions::new()
            .with_timeout(Duration::from_secs(30))
            .with_allow_http(endpoint.starts_with("http://"));
        let http = ReqwestConnector::default()
            .connect(&options)
            .map_err(|e| format!("role_arn: {e}"))?;
        Ok(AssumedRole {
            role_arn: role_arn.to_string(),
            session_name: session_name.to_string(),
            external_id: None,
            endpoint: endpoint.trim_end_matches('/').to_string(),
            region: region.to_string(),
            http,
            source,
            current: Mutex::new(None),
        })
    }

    /// The external id the role's trust policy asks for (singer-io taps' `external_id`).
    #[must_use]
    pub fn with_external_id(mut self, external_id: Option<String>) -> AssumedRole {
        self.external_id = external_id.filter(|e| !e.is_empty());
        self
    }

    async fn assume(&self) -> object_store::Result<(Arc<AwsCredential>, SystemTime)> {
        let credential = self.source.get_credential().await?;
        let mut body = format!(
            "Action=AssumeRole&Version=2011-06-15&RoleArn={}&RoleSessionName={}",
            form(&self.role_arn),
            form(&self.session_name)
        );
        if let Some(external_id) = &self.external_id {
            let _ = write!(body, "&ExternalId={}", form(external_id));
        }
        let mut request = http::Request::builder()
            .method("POST")
            .uri(format!("{}/", self.endpoint))
            .header(
                "content-type",
                "application/x-www-form-urlencoded; charset=utf-8",
            )
            .body(HttpRequestBody::from(body.into_bytes()))
            .map_err(|e| failure(format!("STS AssumeRole: {e}")))?;
        AwsAuthorizer::new(&credential, "sts", &self.region)
            .try_authorize(&mut request, None)
            .map_err(|e| failure(format!("STS AssumeRole: signing: {e}")))?;
        let response = self
            .http
            .execute(request)
            .await
            .map_err(|e| failure(format!("STS AssumeRole: {e}")))?;
        let status = response.status();
        let bytes = response
            .into_body()
            .bytes()
            .await
            .map_err(|e| failure(format!("STS AssumeRole: {e}")))?;
        let xml = String::from_utf8_lossy(&bytes);
        if !status.is_success() {
            let message = element(&xml, "Message").unwrap_or(&xml);
            return Err(failure(format!(
                "STS AssumeRole {}: {message} (HTTP {})",
                self.role_arn,
                status.as_u16()
            )));
        }
        let field = |tag: &str| {
            element(&xml, tag)
                .map(str::to_string)
                .ok_or_else(|| failure(format!("STS AssumeRole: the answer has no {tag}")))
        };
        let expires = expiration(&field("Expiration")?)
            .ok_or_else(|| failure("STS AssumeRole: the answer's Expiration".into()))?;
        Ok((
            Arc::new(AwsCredential {
                key_id: field("AccessKeyId")?,
                secret_key: field("SecretAccessKey")?,
                token: Some(field("SessionToken")?),
            }),
            expires,
        ))
    }
}

#[async_trait::async_trait]
impl CredentialProvider for AssumedRole {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        let mut current = self.current.lock().await;
        if let Some((credential, expires)) = current.as_ref()
            && SystemTime::now() + EARLY < *expires
        {
            return Ok(credential.clone());
        }
        let (credential, expires) = self.assume().await?;
        *current = Some((credential.clone(), expires));
        Ok(credential)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn answers_are_read_and_values_encoded() {
        let xml = "<AssumeRoleResponse><AssumeRoleResult><Credentials>\
            <AccessKeyId>ASIA1</AccessKeyId><SecretAccessKey>s/k+</SecretAccessKey>\
            <SessionToken>tok</SessionToken><Expiration>2026-12-03T06:00:00Z</Expiration>\
            </Credentials></AssumeRoleResult></AssumeRoleResponse>";
        assert_eq!(element(xml, "AccessKeyId"), Some("ASIA1"));
        assert_eq!(element(xml, "SecretAccessKey"), Some("s/k+"));
        assert_eq!(
            expiration("2026-12-03T06:00:00Z"),
            Some(SystemTime::UNIX_EPOCH + Duration::from_hours(498_966))
        );
        assert_eq!(
            form("arn:aws:iam::1:role/a b"),
            "arn%3Aaws%3Aiam%3A%3A1%3Arole%2Fa%20b"
        );
    }

    /// A fake STS: counts calls and answers with keys that expire after `lifetime`.
    async fn sts(lifetime: i64) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buffer = vec![0u8; 16384];
                let n = socket.read(&mut buffer).await.unwrap();
                let request = String::from_utf8_lossy(&buffer[..n]).to_string();
                let call = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let expires = chrono::Utc::now() + chrono::Duration::seconds(lifetime);
                // `guarded`'s trust policy asks for the external id x-1.
                let known = request.contains("RoleArn=arn%3Aaws%3Aiam%3A%3A1%3Arole%2Fwriter")
                    || (request.contains("RoleArn=arn%3Aaws%3Aiam%3A%3A1%3Arole%2Fguarded")
                        && request.contains("&ExternalId=x-1"));
                let body = if known
                    && request
                        .to_lowercase()
                        .contains("authorization: aws4-hmac-sha256")
                {
                    format!(
                        "<AssumeRoleResponse><AssumeRoleResult><Credentials>\
                         <AccessKeyId>ASIA{call}</AccessKeyId><SecretAccessKey>s</SecretAccessKey>\
                         <SessionToken>t{call}</SessionToken><Expiration>{}</Expiration>\
                         </Credentials></AssumeRoleResult></AssumeRoleResponse>",
                        expires.format("%Y-%m-%dT%H:%M:%SZ")
                    )
                } else {
                    String::new()
                };
                let status = if body.is_empty() {
                    "403 Forbidden"
                } else {
                    "200 OK"
                };
                let answer = format!(
                    "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(answer.as_bytes()).await.unwrap();
            }
        });
        (format!("http://{address}"), calls)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_role_is_assumed_once_and_again_before_its_keys_expire() {
        // SAFETY: tests in this module set these variables and nothing reads them meanwhile.
        unsafe {
            std::env::set_var("AWS_ACCESS_KEY_ID", "source-key");
            std::env::set_var("AWS_SECRET_ACCESS_KEY", "source-secret");
        }
        let (endpoint, calls) = sts(3600).await;
        // SAFETY: as above: only this test sets and reads it.
        unsafe { std::env::set_var("AWS_ENDPOINT_URL_STS", &endpoint) };
        let role = AssumedRole::new("arn:aws:iam::1:role/writer", "mage", "us-east-1").unwrap();
        let first = role.get_credential().await.unwrap();
        let again = role.get_credential().await.unwrap();
        assert_eq!(first.key_id, "ASIA0");
        assert_eq!(again.key_id, "ASIA0");
        assert_eq!(first.token.as_deref(), Some("t0"));
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);

        // Keys that expire within five minutes are asked for again.
        let (endpoint, calls) = sts(120).await;
        // SAFETY: as above: only this test sets and reads it.
        unsafe { std::env::set_var("AWS_ENDPOINT_URL_STS", &endpoint) };
        let role = AssumedRole::new("arn:aws:iam::1:role/writer", "mage", "us-east-1").unwrap();
        role.get_credential().await.unwrap();
        let second = role.get_credential().await.unwrap();
        assert_eq!(second.key_id, "ASIA1");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);

        // A role whose trust policy asks for an external id: with it, and without.
        let guarded = AssumedRole::new("arn:aws:iam::1:role/guarded", "mage", "us-east-1")
            .unwrap()
            .with_external_id(Some("x-1".into()));
        assert!(guarded.get_credential().await.is_ok());
        let without = AssumedRole::new("arn:aws:iam::1:role/guarded", "mage", "us-east-1").unwrap();
        assert!(without.get_credential().await.is_err());

        // A refused role says so.
        let refused = AssumedRole::new("arn:aws:iam::1:role/other", "mage", "us-east-1").unwrap();
        let error = refused.get_credential().await.unwrap_err().to_string();
        assert!(
            error.contains("STS AssumeRole arn:aws:iam::1:role/other"),
            "{error}"
        );
        // SAFETY: as above; the test is done with them.
        unsafe {
            std::env::remove_var("AWS_ENDPOINT_URL_STS");
            std::env::remove_var("AWS_ACCESS_KEY_ID");
            std::env::remove_var("AWS_SECRET_ACCESS_KEY");
        }
    }
}
