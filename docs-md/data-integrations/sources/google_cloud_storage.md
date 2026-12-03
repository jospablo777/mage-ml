# Google Cloud Storage

## Configuration

To set up the Google Cloud Storage source, provide the following configuration parameters:

| Key                             | Description                                                                                                                                                               | Sample Value                                |
| ------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------ |
| `path_to_credentials_json_file` | Path to a service account's key file. Without it or `credentials_info`, the credentials come from the environment (on GCP, the instance's service account).           | `/path/to/service_account_credentials.json` |
| `bucket`                        | Name of the bucket to read.                                                                                                                                               | `my_bucket`                                |
| `file_type`                     | `parquet` or `csv`: each object whose name ends in `.<file_type>` is a stream.                                                                                            | `parquet`                                  |
| `credentials_info`              | A service account's key, as a dictionary.                                                                                                                                 | Structure shown below                     |
| `prefix`                        | Start of the names to read, as text: `sales_data_` matches `sales_data_2024.csv`.                                                                                         | `sales_data_`                              |

<br/>

**`credentials_info` structure:**

```yaml
type: str
project_id: str
private_key_id: str
private_key: str
client_email: str
client_id: str
auth_uri: str
token_uri: str
auth_provider_x509_cert_url: str
client_x509_cert_url: str
universe_domain: str
```

<br/>

## How the source reads

The source runs on the engine (`mage-service`), installed with
`uv pip install "mage-ml[integrations]"`. It writes the catalog and records that MageML's
Python program wrote, which it replaced.

- Each non-empty object under the prefix whose name ends in `.<file_type>` is a stream,
  named after the object without its extension, dots made `_` (`data/orders.v2.csv` gives
  `data/orders_v2`). A sync of a stream reads every object of that name, whatever its
  extension.
- CSV and Parquet are read as the [Amazon S3 source](amazon_s3.md)
  reads them. Streams have no `_s3_last_modified`, and every sync reads the whole stream.
- `STORAGE_EMULATOR_HOST` points the source at an emulator, as Google's libraries do.
- Different from the Python program: with several streams selected it wrote every selected
  stream's objects into each stream, and it decoded some Latin-1 files as other encodings.
