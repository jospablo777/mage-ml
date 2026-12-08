//! singer-io's AWS taps' names (tap-dynamodb, tap-s3-csv) for settings MageML has under its
//! own (`SINGER_GAPS` E3, E4): `account_id` with `role_name` as the `role_arn` to assume,
//! `region_name` as `aws_region`; `external_id` and `request_timeout` are read as they are.
//! A MageML name given too wins.

use crate::PyValue;

fn missing(config: &PyValue, key: &str) -> bool {
    match config.get(key) {
        None | Some(PyValue::Null) => true,
        Some(PyValue::Str(s)) => s.is_empty(),
        Some(_) => false,
    }
}

fn text(config: &PyValue, key: &str) -> Option<String> {
    config
        .get(key)
        .and_then(PyValue::py_str)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// The config with the taps' names in MageML's.
pub fn tap_aws_config(config: &PyValue) -> PyValue {
    let mut config = config.clone();
    if missing(&config, "role_arn")
        && let (Some(account), Some(role)) =
            (text(&config, "account_id"), text(&config, "role_name"))
    {
        config.set(
            "role_arn",
            PyValue::Str(format!("arn:aws:iam::{account}:role/{role}")),
        );
    }
    if missing(&config, "aws_region")
        && let Some(region) = text(&config, "region_name")
    {
        config.set("aws_region", PyValue::Str(region));
    }
    config
}

/// `request_timeout` in seconds, where given and positive.
pub fn request_timeout(config: &PyValue) -> Option<std::time::Duration> {
    text(config, "request_timeout")
        .and_then(|t| t.parse::<f64>().ok())
        .filter(|t| *t > 0.0 && t.is_finite())
        .map(std::time::Duration::from_secs_f64)
}

/// `external_id`, for a role whose trust policy asks for one.
pub fn external_id(config: &PyValue) -> Option<String> {
    text(config, "external_id")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_taps_role_and_region_take_their_place() {
        let tap = tap_aws_config(
            &PyValue::parse(
                r#"{"account_id": "123456789012", "role_name": "reader", "external_id": "x-1", "region_name": "eu-west-1", "request_timeout": "300"}"#,
            )
            .unwrap(),
        );
        assert_eq!(
            tap.get("role_arn").and_then(PyValue::as_str),
            Some("arn:aws:iam::123456789012:role/reader")
        );
        assert_eq!(
            tap.get("aws_region").and_then(PyValue::as_str),
            Some("eu-west-1")
        );
        assert_eq!(external_id(&tap).as_deref(), Some("x-1"));
        assert_eq!(
            request_timeout(&tap),
            Some(std::time::Duration::from_secs(300))
        );
        let ours = tap_aws_config(
            &PyValue::parse(
                r#"{"role_arn": "arn:aws:iam::1:role/mine", "account_id": "2", "role_name": "r", "aws_region": "us-east-1", "region_name": "eu-west-1"}"#,
            )
            .unwrap(),
        );
        assert_eq!(
            ours.get("role_arn").and_then(PyValue::as_str),
            Some("arn:aws:iam::1:role/mine")
        );
        assert_eq!(
            ours.get("aws_region").and_then(PyValue::as_str),
            Some("us-east-1")
        );
        assert_eq!(request_timeout(&ours), None);
    }
}
