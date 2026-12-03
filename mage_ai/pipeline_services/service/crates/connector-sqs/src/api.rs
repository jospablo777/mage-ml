//! SQS's JSON protocol ([`mage_aws::JsonApi`]): a POST to the endpoint with the action in
//! `X-Amz-Target`, signed with SigV4.

use std::time::Duration;

use mage_aws::{CallError, Credentials, JsonApi, Protocol};
use mage_stream_ports::ConnectorError;
use serde_json::Value;

pub const PROTOCOL: Protocol = Protocol {
    name: "SQS",
    signing_name: "sqs",
    target: "AmazonSQS",
    json_version: "1.0",
    retryable: &[
        "ThrottlingException",
        "RequestThrottled",
        "ExpiredToken",
        "ExpiredTokenException",
        "ServiceUnavailable",
        "InternalError",
        "KmsThrottled",
    ],
};

fn connector_error(error: CallError) -> ConnectorError {
    if error.retryable {
        ConnectorError::retryable(error.message)
    } else {
        ConnectorError::fatal(error.message)
    }
}

pub struct Api(JsonApi);

impl Api {
    /// None: AWS's own endpoint in `region`.
    pub fn new(
        endpoint: Option<&str>,
        region: &str,
        timeout: Duration,
    ) -> Result<Api, ConnectorError> {
        // The environment's credentials, as the S3 sink resolves them (AWS_ACCESS_KEY_ID,
        // AWS_WEB_IDENTITY_TOKEN_FILE, the ECS and instance roles).
        let credentials = mage_aws::provider(Credentials::Environment, region)
            .map_err(|e| ConnectorError::fatal(format!("SQS credentials: {e}")))?;
        let endpoint = endpoint.map(|e| e.trim_end_matches('/').to_string());
        JsonApi::new(PROTOCOL, endpoint, region, credentials, timeout)
            .map(Api)
            .map_err(ConnectorError::fatal)
    }

    pub fn endpoint(&self) -> &str {
        self.0.endpoint()
    }

    pub async fn call(&self, action: &str, body: &Value) -> Result<Value, ConnectorError> {
        let payload = serde_json::to_vec(body).expect("JSON");
        let bytes = self
            .0
            .call(action, payload)
            .await
            .map_err(connector_error)?;
        if bytes.is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_slice(&bytes).map_err(|e| {
            ConnectorError::retryable(format!("SQS {action}: the answer is not JSON: {e}"))
        })
    }
}

/// An error answer, retryable when trying again can succeed.
#[cfg(test)]
pub fn error(action: &str, status: u16, body: &[u8]) -> ConnectorError {
    connector_error(mage_aws::answer_error(&PROTOCOL, action, status, body))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_name_their_kind_and_say_whether_to_try_again() {
        let missing = error(
            "GetQueueUrl",
            400,
            br#"{"__type":"com.amazonaws.sqs#QueueDoesNotExist","message":"no queue"}"#,
        );
        assert!(!missing.retryable);
        assert_eq!(
            missing.message,
            "SQS GetQueueUrl: QueueDoesNotExist no queue (HTTP 400)"
        );
        assert!(
            error(
                "ReceiveMessage",
                400,
                br#"{"__type":"ThrottlingException"}"#
            )
            .retryable
        );
        assert!(error("ReceiveMessage", 503, b"down").retryable);
    }
}
