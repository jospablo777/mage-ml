//! Kinesis Data Streams' JSON protocol (1.1, [`mage_aws::JsonApi`]): a POST to the endpoint
//! with the action in `X-Amz-Target`, signed with SigV4.

use std::time::Duration;

use mage_aws::{CallError, Credentials, JsonApi, Protocol};
use mage_stream_ports::ConnectorError;
use serde_json::Value;

pub const PROTOCOL: Protocol = Protocol {
    name: "Kinesis",
    signing_name: "kinesis",
    target: "Kinesis_20131202",
    json_version: "1.1",
    retryable: &[
        "ProvisionedThroughputExceededException",
        "LimitExceededException",
        "ThrottlingException",
        "ExpiredTokenException",
        "KMSThrottlingException",
        "InternalFailure",
        "ServiceUnavailable",
        "ResourceInUseException",
    ],
};

/// The region and endpoint boto3 uses: the settings', else `AWS_REGION`, `AWS_DEFAULT_REGION`,
/// and `AWS_ENDPOINT_URL_KINESIS` or `AWS_ENDPOINT_URL` (an emulator, a VPC endpoint).
pub fn region_and_endpoint(
    region: Option<String>,
    endpoint: Option<String>,
) -> Result<(String, Option<String>), ConnectorError> {
    let env = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
    let region = region
        .or_else(|| env("AWS_REGION"))
        .or_else(|| env("AWS_DEFAULT_REGION"))
        .ok_or_else(|| {
            ConnectorError::fatal(
                "Kinesis needs a region: set region, or AWS_REGION in the environment.",
            )
        })?;
    Ok((region, mage_aws::endpoint(endpoint, "KINESIS")))
}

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
            .map_err(|e| ConnectorError::fatal(format!("Kinesis credentials: {e}")))?;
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
            ConnectorError::retryable(format!("Kinesis {action}: the answer is not JSON: {e}"))
        })
    }
}

/// An error answer, retryable when trying again can succeed.
pub fn error(action: &str, status: u16, body: &[u8]) -> ConnectorError {
    connector_error(mage_aws::answer_error(&PROTOCOL, action, status, body))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_say_whether_to_try_again() {
        let missing = error(
            "PutRecords",
            400,
            br#"{"__type":"ResourceNotFoundException","message":"Stream x not found"}"#,
        );
        assert!(!missing.retryable);
        assert_eq!(
            missing.message,
            "Kinesis PutRecords: ResourceNotFoundException Stream x not found (HTTP 400)"
        );
        assert!(
            error(
                "GetRecords",
                400,
                br#"{"__type":"ProvisionedThroughputExceededException"}"#
            )
            .retryable
        );
    }
}
