# Amazon DynamoDB

*Use MageML to extract data from Amazon DynamoDB tables using AWS credentials or IAM roles.*

## Overview

Amazon DynamoDB is a managed NoSQL database service. MageML can use DynamoDB as a source to extract data from your tables into your pipelines.

## Configuration

To connect MageML to DynamoDB, add a source block with the following configuration in your data integration pipeline.

| Key | Description | Example value |
| --- | --- | --- |
| `aws_access_key_id` | Your AWS access key ID; with `aws_secret_access_key`, or neither. | `AKIA...` |
| `aws_secret_access_key` | Your AWS secret access key. | `abc123xyz789...` |
| `aws_session_token` | (Optional) The session token of temporary keys. | |
| `aws_region` | AWS region of your tables. Defaults to `us-west-2`. | `us-west-2` |
| `role_arn` | (Optional) An IAM role to assume with the environment's credentials, when no keys are given. | `arn:aws:iam::123456789012:role/mage-role` |
| `role_session_name` | (Optional) The assumed role's session name. Defaults to `mage-data-integration`. | |
| `aws_endpoint` | (Optional) Another endpoint: DynamoDB Local, a VPC endpoint. `AWS_ENDPOINT_URL_DYNAMODB` sets it too. | `http://localhost:8000` |
| `discover_sample_size` | (Optional) Items discovery types the attributes from. Defaults to 1,000; 0 reads every item. | `1000` |

Without keys or `role_arn`, the source uses the environment's credentials: `AWS_*`
variables, web identity (IRSA on EKS), the ECS task role and the EC2 instance profile.

### A tap-dynamodb config

From 0.7.0 the source also reads singer-io tap-dynamodb's names; a MageML name given as
well wins:

| tap-dynamodb | Read as |
| --- | --- |
| `account_id` with `role_name` | the `role_arn` `arn:aws:iam::<account_id>:role/<role_name>` |
| `external_id` | the external id sent with the role's AssumeRole, for a trust policy that asks for one |
| `region_name` | `aws_region` |
| `request_timeout` | the seconds a request may take |
| `use_local_dynamo` | `aws_endpoint` `http://localhost:8000`, DynamoDB Local's default |

## Permissions

The IAM user or role needs:

- `dynamodb:ListTables`, to list the tables and test the connection
- `dynamodb:DescribeTable`, to discover a table's key
- `dynamodb:Scan`, to read the items

## How the source reads

The source runs on the engine (`mage-service`), installed with
`uv pip install "mage-ml[integrations]"`. It replaced MageML's Python program.

- A stream per table, `FULL_TABLE`, keyed by the table's key.
- Discovery types the attributes of the table's definitions (the key not null, an index's
  key nullable), then every attribute of the first `discover_sample_size` items, each
  allowing null: text (`S`, and `B` as base64), number (`N`), boolean, array (sets and
  lists), object (maps). A set, or a list whose items share a type, says its items' type:
  a list of maps is a `JSONB[]` column in PostgreSQL.
- Records hold the values: text, exact numbers (integers with every digit, decimals as
  DynamoDB keeps them), booleans, nulls, lists for sets and lists, objects for maps,
  base64 text for bytes.
- A sync scans the table in 1 MB pages and asks for the selected attributes only; the next
  page is read while one is written, and a page is kept as its text, each item read as it
  is written. 50,000 items: 0.6 s and 29 MB (the Python program: 2.4 s and 137 MB). Throttling and
  DynamoDB's own failures are tried again (10 tries per call); a read cut short after that
  continues from the last page whose rows were written.
- Different from the Python program: it wrote each value in DynamoDB's typed form
  (`{"N": "2"}`) and, through its catalog, only the key's attributes; it read 100 items per
  request, had no endpoint setting, needed keys unless `role_arn` was set, failed the
  connection test on DynamoDB Local and VPC endpoints (DescribeEndpoints), and discovered
  nothing without named streams.

The [DynamoDB to PostgreSQL tutorial](../../guides/dynamodb-to-postgres.md) copies a table and
updates its changed rows.
