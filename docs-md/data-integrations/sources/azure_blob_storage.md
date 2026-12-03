# Azure Blob Storage

![Azure Blob Storage](https://user-images.githubusercontent.com/80284865/212203409-7f9660ba-abf1-4a1c-9e86-0d699ed04381.png)

<br/>

## Configuration

To set up the Azure Blob Storage source, provide the following configuration parameters:

| Key                | Description                                                                                                     | Sample Value |
| ------------------ | -------------------------------------------------------------------------------------------------------------- | ------------ |
| `connection_string` | Storage account connection string.                                                                             | `BlobEndpoint=https://xxx.blob.core.windows.net/;yyyyyy&sig=testsig` |
| `container_name`    | The name of the Blob storage container where the data is stored.                                                | `testcontainer` |
| `prefix`            | Path within the container where files are located. Do not include the container name or table name in this path. | `users/ds/20221225` |

<br/>

## How to Find Connection String

- **Option 1:** Get the connection string from your Storage Account's Access Keys:
  [Microsoft documentation](https://learn.microsoft.com/en-us/answers/questions/1071173/where-can-i-find-storage-account-connection-string)

- **Option 2:** If you want to restrict access to the storage account, generate a **Shared Access Signature (SAS)** token and build the connection string:
  [Microsoft documentation](https://learn.microsoft.com/en-us/azure/applied-ai-services/form-recognizer/create-sas-tokens?view=form-recog-3.0.0#create-your-sas-tokens)

<br/>

## How the source reads

The source runs on the engine (`mage-service`), installed with
`uv pip install "mage-ml[integrations]"`. It writes the catalog and records that MageML's
Python program wrote, which it replaced.

- One stream, named after the folders of the first non-empty blob under the prefix
  (`users/ds/20221225/a.csv` gives `users_ds_20221225`) and typed by it. A sync reads every
  non-empty blob under the prefix, in name order; blobs with other columns give nulls for
  the missing ones.
- A blob is CSV or Parquet by `.csv` or `.parquet` in its name, read as the
  [Amazon S3 source](amazon_s3.md) reads them; other blobs have no
  rows. Every sync reads the whole stream.
- The connection string names the account (`AccountName` and `AccountKey`, or a
  `SharedAccessSignature`), and `BlobEndpoint` or `EndpointSuffix` for other endpoints.
  `UseDevelopmentStorage=true` reaches Azurite at `AZURITE_BLOB_STORAGE_URL` (by default
  `http://127.0.0.1:10000`).
- Different from the Python program: CSV that is not UTF-8 is decoded from the encoding it
  looks like (the Python program failed on it), and a missing prefix reads the container.
