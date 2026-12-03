# Amazon DynamoDB

## Config

| Key | Description | Sample value
| --- | --- | --- |
| `aws_access_key_id` | AWS access key ID; with `aws_secret_access_key`, or neither. | `abc123` |
| `aws_secret_access_key` | AWS secret access key. | `xyz123` |
| `aws_session_token` | (Optional) The session token of temporary keys. | |
| `aws_region` | Region of the tables. | `us-west-2` (default value) |
| `role_arn` | (Optional) An IAM role assumed with the environment's credentials, when no keys are given. | `arn:aws:iam::111111:role/example-role` |
| `role_session_name` | (Optional) The assumed role's session name. | `mage-data-integration` (default value) |
| `aws_endpoint` | (Optional) Another endpoint: DynamoDB Local, a VPC endpoint. `AWS_ENDPOINT_URL_DYNAMODB` sets it too. | `http://localhost:8000` |
| `discover_sample_size` | (Optional) Items discovery types the attributes from; 0 reads every item. | `1000` (default value) |

Without keys or `role_arn`, the environment's credentials are used: `AWS_*` variables, web
identity, the ECS and instance roles.

<br />
