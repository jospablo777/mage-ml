//! Files in object storage for Rust blocks (feature `storage`): Amazon S3 and S3-compatible
//! stores (`MinIO`, IBM Cloud Object Storage, Cloudflare R2), Google Cloud Storage and Azure
//! Blob Storage, read and written by Polars.
//!
//! Reads are lazy scans: a filter or a column selection on the result reaches the file, so
//! a Parquet scan downloads only the row groups and columns it needs. Paths are URLs
//! (`s3://bucket/key`, `gs://`, `gcs://`, `az://`, `abfss://`) or local paths, and may hold
//! globs (`s3://bucket/events/*.parquet`).
//!
//! Credentials come from the block's `io_config` profile, with the keys MageML's Python
//! clients use, and otherwise from the environment and the provider's own files
//! (`~/.aws/credentials`, instance roles, workload identity):
//!
//! - S3: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_REGION` and
//!   `AWS_ENDPOINT` (for S3-compatible stores; `http://` endpoints are allowed).
//! - IBM Cloud Object Storage: the S3 keys, or a COS profile's `IBM_COS_ENDPOINT`,
//!   `IBM_COS_HMAC_ACCESS_KEY_ID` and `IBM_COS_HMAC_SECRET_ACCESS_KEY`. Only HMAC keys: COS
//!   takes IAM API keys as bearer tokens, which S3 clients don't send.
//! - Google Cloud Storage: `GOOGLE_SERVICE_ACC_KEY_FILEPATH`, or `GOOGLE_SERVICE_ACC_KEY`
//!   (the key itself).
//! - Azure: `AZURE_STORAGE_ACCOUNT_NAME`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET` and
//!   `AZURE_TENANT_ID`.
//!
//! ```ignore
//! use mage::prelude::*;
//! use mage::storage::Storage;
//!
//! fn load_data(vars: Vars) -> Result<LazyFrame> {
//!     let day: String = vars.get("day")?;
//!     Ok(Storage::connect()?
//!         .scan_parquet("s3://events/*.parquet")?
//!         .filter(col("day").eq(lit(day))))
//! }
//!
//! fn export_data(scores: DataFrame) -> Result<()> {
//!     Storage::connect()?.write_parquet(&scores, "s3://scores/latest.parquet")
//! }
//! ```
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use polars::io::cloud::{AmazonS3ConfigKey, AzureConfigKey, CloudOptions, GoogleConfigKey};

use crate::prelude::*;

/// `object_store`'s key for plain HTTP endpoints, which Polars does not re-export.
fn allow_http() -> AmazonS3ConfigKey {
    "aws_allow_http"
        .parse()
        .expect("object_store knows aws_allow_http")
}

/// A client for the object stores of one `io_config` profile.
#[derive(Clone, Debug, Default)]
pub struct Storage {
    settings: HashMap<String, String>,
}

/// Which provider a path is on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Provider {
    S3,
    Gcs,
    Azure,
    Local,
}

fn provider(path: &str) -> Result<Provider> {
    let Some((scheme, _)) = path.split_once("://") else {
        return Ok(Provider::Local);
    };
    Ok(match scheme.to_ascii_lowercase().as_str() {
        "s3" | "s3a" => Provider::S3,
        "gs" | "gcs" => Provider::Gcs,
        "az" | "azure" | "abfs" | "abfss" | "adl" => Provider::Azure,
        "file" => Provider::Local,
        other => {
            bail!("{other}:// paths are not supported; use s3://, gs://, az:// or a local path")
        }
    })
}

impl Storage {
    /// The client of the block's `io_config` profile; without one, the environment's
    /// credentials and the provider's own files, as for a local path.
    pub fn connect() -> Result<Self> {
        Ok(Self::with_settings(crate::profile::settings_or_empty()?))
    }

    /// A client with these settings (the `io_config` keys above); empty settings use the
    /// environment's credentials.
    pub fn with_settings(settings: HashMap<String, String>) -> Self {
        Self { settings }
    }

    fn setting(&self, key: &str) -> Option<&str> {
        self.settings
            .get(key)
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
    }

    /// The Polars cloud options for a path; None for local paths.
    pub fn cloud_options(&self, path: &str) -> Result<Option<CloudOptions>> {
        Ok(match provider(path)? {
            Provider::Local => None,
            Provider::S3 => Some(CloudOptions::default().with_aws(self.s3_config()?)),
            Provider::Gcs => Some(CloudOptions::default().with_gcp(self.gcs_config())),
            Provider::Azure => Some(CloudOptions::default().with_azure(self.azure_config())),
        })
    }

    /// The first of these settings that has a value.
    fn first_setting(&self, keys: &[&str]) -> Option<&str> {
        keys.iter().find_map(|key| self.setting(key))
    }

    /// The S3 client's settings. A COS profile's `IBM_COS_*` keys stand for the AWS ones, so
    /// the profile Python blocks use for COS works here; it needs HMAC keys.
    fn s3_config(&self) -> Result<Vec<(AmazonS3ConfigKey, String)>> {
        self.s3_config_with(std::env::var_os("AWS_ACCESS_KEY_ID").is_some())
    }

    /// `env_has_keys`: S3 keys in the environment, which apply when the profile has none.
    fn s3_config_with(&self, env_has_keys: bool) -> Result<Vec<(AmazonS3ConfigKey, String)>> {
        const ACCESS_KEY: &[&str] = &["AWS_ACCESS_KEY_ID", "IBM_COS_HMAC_ACCESS_KEY_ID"];
        let mut config: Vec<(AmazonS3ConfigKey, String)> = [
            (AmazonS3ConfigKey::AccessKeyId, ACCESS_KEY),
            (
                AmazonS3ConfigKey::SecretAccessKey,
                &["AWS_SECRET_ACCESS_KEY", "IBM_COS_HMAC_SECRET_ACCESS_KEY"][..],
            ),
            (AmazonS3ConfigKey::Token, &["AWS_SESSION_TOKEN"][..]),
            (AmazonS3ConfigKey::Region, &["AWS_REGION"][..]),
        ]
        .into_iter()
        .filter_map(|(key, names)| Some((key, self.first_setting(names)?.to_string())))
        .collect();
        if self.setting("IBM_COS_ENDPOINT").is_some()
            && self.first_setting(ACCESS_KEY).is_none()
            && !env_has_keys
            && self
                .first_setting(&[
                    "IBM_COS_API_KEY",
                    "IBM_CLOUD_API_KEY",
                    "IBM_CLOUD_TRUSTED_PROFILE",
                ])
                .is_some()
        {
            bail!(
                "Rust blocks reach IBM Cloud Object Storage with HMAC keys: add \
                 IBM_COS_HMAC_ACCESS_KEY_ID and IBM_COS_HMAC_SECRET_ACCESS_KEY to the profile \
                 (a COS service credential with HMAC on). An IAM API key or trusted profile \
                 works only in Python blocks."
            );
        }
        if let Some(endpoint) = self.first_setting(&["AWS_ENDPOINT", "IBM_COS_ENDPOINT"]) {
            if endpoint.starts_with("http://") {
                config.push((allow_http(), "true".to_string()));
            }
            config.push((AmazonS3ConfigKey::Endpoint, endpoint.to_string()));
        }
        Ok(config)
    }

    fn gcs_config(&self) -> Vec<(GoogleConfigKey, String)> {
        let mut config = Vec::new();
        if let Some(path) = self.setting("GOOGLE_SERVICE_ACC_KEY_FILEPATH") {
            config.push((GoogleConfigKey::ServiceAccount, path.to_string()));
        } else if let Some(key) = self.setting("GOOGLE_SERVICE_ACC_KEY") {
            config.push((GoogleConfigKey::ServiceAccountKey, key.to_string()));
        }
        config
    }

    fn azure_config(&self) -> Vec<(AzureConfigKey, String)> {
        let mut config = Vec::new();
        for (key, name) in [
            (AzureConfigKey::AccountName, "AZURE_STORAGE_ACCOUNT_NAME"),
            (AzureConfigKey::ClientId, "AZURE_CLIENT_ID"),
            (AzureConfigKey::ClientSecret, "AZURE_CLIENT_SECRET"),
            (AzureConfigKey::AuthorityId, "AZURE_TENANT_ID"),
        ] {
            if let Some(value) = self.setting(name) {
                config.push((key, value.to_string()));
            }
        }
        config
    }

    /// A lazy scan of the Parquet files at a path or glob.
    pub fn scan_parquet(&self, path: &str) -> Result<LazyFrame> {
        let args = ScanArgsParquet {
            cloud_options: self.cloud_options(path)?,
            ..Default::default()
        };
        LazyFrame::scan_parquet(PlRefPath::new(path), args)
            .with_context(|| format!("Could not read {path}"))
    }

    /// The Parquet files at a path or glob, read whole.
    pub fn read_parquet(&self, path: &str) -> Result<DataFrame> {
        self.scan_parquet(path)?
            .collect()
            .with_context(|| format!("Could not read {path}"))
    }

    /// A lazy scan of the CSV files at a path or glob, with a header row.
    pub fn scan_csv(&self, path: &str) -> Result<LazyFrame> {
        LazyCsvReader::new(PlRefPath::new(path))
            .with_has_header(true)
            .with_cloud_options(self.cloud_options(path)?)
            .finish()
            .with_context(|| format!("Could not read {path}"))
    }

    /// The CSV files at a path or glob, read whole.
    pub fn read_csv(&self, path: &str) -> Result<DataFrame> {
        self.scan_csv(path)?
            .collect()
            .with_context(|| format!("Could not read {path}"))
    }

    /// Writes a frame to one Parquet file, replacing it. The file appears whole or not at
    /// all, in object stores and in local folders.
    pub fn write_parquet(&self, frame: &DataFrame, path: &str) -> Result<()> {
        self.sink(
            frame.clone().lazy(),
            path,
            FileWriteFormat::Parquet(Arc::new(ParquetWriteOptions::default())),
        )
    }

    /// Writes a lazy frame to one Parquet file without collecting it first: Polars streams
    /// the rows to the file.
    pub fn sink_parquet(&self, frame: LazyFrame, path: &str) -> Result<()> {
        self.sink(
            frame,
            path,
            FileWriteFormat::Parquet(Arc::new(ParquetWriteOptions::default())),
        )
    }

    /// Writes a frame to one CSV file with a header row, replacing it.
    pub fn write_csv(&self, frame: &DataFrame, path: &str) -> Result<()> {
        self.sink(
            frame.clone().lazy(),
            path,
            FileWriteFormat::Csv(CsvWriterOptions::default()),
        )
    }

    /// Object stores publish an upload only when it completes. A local file is written in
    /// a staging folder beside the target and renamed into place, so a reader never sees
    /// half a file and a write that fails leaves the previous file as it was.
    fn sink(&self, frame: LazyFrame, path: &str, format: FileWriteFormat) -> Result<()> {
        if provider(path)? != Provider::Local {
            return self.sink_to(frame, path, format);
        }
        let target = Path::new(path.strip_prefix("file://").unwrap_or(path));
        let name = target
            .file_name()
            .with_context(|| format!("{path} names no file"))?;
        let folder = target
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        // Local folders are created as object stores create key prefixes.
        let staging = folder.join(format!(".tmp-{}", unique_suffix()));
        fs::create_dir_all(&staging)
            .with_context(|| format!("Could not create the folder of {path}"))?;
        let staged = staging.join(name);
        let written = staged
            .to_str()
            .with_context(|| format!("{} is not UTF-8", staged.display()))
            .and_then(|staged| self.sink_to(frame, staged, format))
            .and_then(|()| {
                fs::rename(&staged, target)
                    .with_context(|| format!("Could not move the written file to {path}"))
            });
        discard(&staging);
        written
    }

    fn sink_to(&self, frame: LazyFrame, path: &str, format: FileWriteFormat) -> Result<()> {
        let args = UnifiedSinkArgs {
            // A local write's staging folder is made by `sink`, and must stay removed
            // once a failed write is discarded.
            mkdir: false,
            cloud_options: self.cloud_options(path)?.map(Arc::new),
            ..Default::default()
        };
        frame
            .sink(
                SinkDestination::File {
                    target: SinkTarget::Path(PlRefPath::new(path)),
                },
                format,
                args,
            )
            .and_then(polars::prelude::LazyFrame::collect)
            .with_context(|| format!("Could not write {path}"))?;
        Ok(())
    }
}

/// Removes a staging folder and what is left in it. Polars writes on other threads, and
/// one of them can still create the staged file a moment after a failed sink returned its
/// error; removing only the file left it behind then (I-1103). A folder that got a file
/// while it was being removed is removed again, and once the folder is gone a late writer
/// has nowhere to create one.
fn discard(staging: &Path) {
    for _ in 0..100 {
        match fs::remove_dir_all(staging) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                std::thread::sleep(Duration::from_millis(5));
            }
            _ => return,
        }
    }
}

/// Unique within the machine: the process, the time and a counter for writes in the same
/// nanosecond.
fn unique_suffix() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    let count = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{}-{nanos}-{count}", std::process::id())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn storage(pairs: &[(&str, &str)]) -> Storage {
        Storage::with_settings(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
    }

    #[test]
    fn a_local_write_that_fails_keeps_the_previous_file() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("out.parquet");
        let path = path.to_str().unwrap();
        let store = storage(&[]);
        store
            .write_parquet(&df!("id" => [1, 2]).unwrap(), path)
            .unwrap();

        // The cast fails while the rows stream to the file.
        let failing = df!("id" => ["3", "x"])
            .unwrap()
            .lazy()
            .select([col("id").strict_cast(DataType::Int32)]);
        assert!(store.sink_parquet(failing, path).is_err());

        let back = store.read_parquet(path).unwrap();
        assert_eq!(
            back.column("id").unwrap().i32().unwrap().to_vec(),
            [Some(1), Some(2)],
            "the previous file must be unchanged"
        );
        let names: Vec<_> = fs::read_dir(folder.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(names, ["out.parquet"], "no temporary file may be left");
    }

    #[test]
    fn a_staging_folder_that_gets_a_late_file_is_still_removed() {
        let folder = tempfile::tempdir().unwrap();
        let staging = folder.path().join(".tmp-late");
        fs::create_dir_all(&staging).unwrap();
        // A writer that keeps creating the staged file for a while, as a sink's thread
        // can after the sink failed; it stops when the folder is gone.
        let late = staging.join("out.parquet");
        let writer = std::thread::spawn(move || {
            let started = std::time::Instant::now();
            while started.elapsed() < Duration::from_millis(40) {
                let _ = fs::write(&late, b"late");
            }
        });

        discard(&staging);
        writer.join().unwrap();

        assert!(
            !staging.exists(),
            "the staging folder is gone, late file included"
        );
    }

    #[test]
    fn a_local_write_creates_its_folder() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("day=2026-01-31/out.parquet");
        let path = path.to_str().unwrap();

        storage(&[])
            .write_parquet(&df!("id" => [1, 2]).unwrap(), path)
            .unwrap();

        let back = storage(&[]).read_parquet(path).unwrap();
        assert_eq!(back.height(), 2, "the file must hold both rows");
    }

    #[test]
    fn paths_name_their_provider() {
        assert_eq!(provider("s3://b/k.parquet").unwrap(), Provider::S3);
        assert_eq!(provider("S3A://b/k").unwrap(), Provider::S3);
        assert_eq!(provider("gs://b/k").unwrap(), Provider::Gcs);
        assert_eq!(
            provider("abfss://c@a.dfs.core.windows.net/k").unwrap(),
            Provider::Azure
        );
        assert_eq!(provider("/tmp/x.parquet").unwrap(), Provider::Local);
        assert_eq!(provider("file:///tmp/x").unwrap(), Provider::Local);
        let error = provider("ftp://host/x").unwrap_err().to_string();
        assert!(error.contains("ftp:// paths are not supported"), "{error}");
    }

    #[test]
    fn s3_settings_map_to_object_store_keys() {
        let config = storage(&[
            ("AWS_ACCESS_KEY_ID", "id"),
            ("AWS_SECRET_ACCESS_KEY", "secret"),
            ("AWS_SESSION_TOKEN", ""),
            ("AWS_ENDPOINT", "http://127.0.0.1:9000"),
        ])
        .s3_config()
        .unwrap();
        let keys: HashMap<_, _> = config.into_iter().collect();
        assert_eq!(keys[&AmazonS3ConfigKey::AccessKeyId], "id");
        assert_eq!(keys[&AmazonS3ConfigKey::SecretAccessKey], "secret");
        assert_eq!(keys[&AmazonS3ConfigKey::Endpoint], "http://127.0.0.1:9000");
        // An empty value is no value: the environment's applies.
        assert!(!keys.contains_key(&AmazonS3ConfigKey::Token));
        assert_eq!(keys[&allow_http()], "true");
        let https = storage(&[("AWS_ENDPOINT", "https://s3.example.com")])
            .s3_config()
            .unwrap();
        assert_eq!(https.len(), 1);
    }

    #[test]
    fn a_cos_profile_with_hmac_keys_maps_to_s3_keys() {
        // The profile Python blocks use for COS: Rust blocks ignored its IBM_COS_* keys and
        // sent requests to AWS without credentials.
        let config = storage(&[
            (
                "IBM_COS_ENDPOINT",
                "https://s3.us-south.cloud-object-storage.appdomain.cloud",
            ),
            ("IBM_COS_HMAC_ACCESS_KEY_ID", "hmac-id"),
            ("IBM_COS_HMAC_SECRET_ACCESS_KEY", "hmac-secret"),
        ])
        .s3_config()
        .unwrap();
        let keys: HashMap<_, _> = config.into_iter().collect();
        assert_eq!(keys[&AmazonS3ConfigKey::AccessKeyId], "hmac-id");
        assert_eq!(keys[&AmazonS3ConfigKey::SecretAccessKey], "hmac-secret");
        assert_eq!(
            keys[&AmazonS3ConfigKey::Endpoint],
            "https://s3.us-south.cloud-object-storage.appdomain.cloud"
        );
        // AWS keys, when both are set, win.
        let both = storage(&[
            ("AWS_ACCESS_KEY_ID", "aws-id"),
            ("IBM_COS_HMAC_ACCESS_KEY_ID", "hmac-id"),
        ])
        .s3_config()
        .unwrap();
        assert_eq!(
            both[0],
            (AmazonS3ConfigKey::AccessKeyId, "aws-id".to_string())
        );
    }

    #[test]
    fn a_cos_profile_with_only_an_api_key_names_the_hmac_keys() {
        let error = storage(&[
            (
                "IBM_COS_ENDPOINT",
                "https://s3.us-south.cloud-object-storage.appdomain.cloud",
            ),
            ("IBM_CLOUD_API_KEY", "key"),
        ])
        .s3_config_with(false)
        .unwrap_err()
        .to_string();
        assert!(error.contains("IBM_COS_HMAC_ACCESS_KEY_ID"), "{error}");
        // With keys in the environment, those are used.
        let profile = storage(&[
            ("IBM_COS_ENDPOINT", "https://s3.example.com"),
            ("IBM_CLOUD_API_KEY", "key"),
        ]);
        assert!(profile.s3_config_with(true).is_ok());
    }

    #[test]
    fn a_google_key_file_comes_before_the_key() {
        let config = storage(&[
            ("GOOGLE_SERVICE_ACC_KEY_FILEPATH", "/keys/sa.json"),
            ("GOOGLE_SERVICE_ACC_KEY", "{}"),
        ])
        .gcs_config();
        assert_eq!(
            config,
            vec![(GoogleConfigKey::ServiceAccount, "/keys/sa.json".to_string())]
        );
        let key = storage(&[("GOOGLE_SERVICE_ACC_KEY", "{\"type\":\"x\"}")]).gcs_config();
        assert_eq!(key[0].0, GoogleConfigKey::ServiceAccountKey);
    }

    #[test]
    fn local_files_round_trip_and_scans_select_columns() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let frame = df!(
            "id" => [1i64, 2, 3],
            "name" => ["a", "b", "c"],
        )?;
        let client = Storage::default();
        let parquet = directory.path().join("nested/rows.parquet");
        let parquet = parquet.to_str().unwrap();
        client.write_parquet(&frame, parquet)?;
        assert!(client.read_parquet(parquet)?.equals(&frame));
        let picked = client
            .scan_parquet(parquet)?
            .filter(col("id").gt(lit(1)))
            .select([col("name")])
            .collect()?;
        assert_eq!(picked, df!("name" => ["b", "c"])?);

        let csv = directory.path().join("rows.csv");
        let csv = csv.to_str().unwrap();
        client.write_csv(&frame, csv)?;
        assert!(client.read_csv(csv)?.equals(&frame));

        client.sink_parquet(frame.clone().lazy().filter(col("id").eq(lit(2))), parquet)?;
        assert_eq!(client.read_parquet(parquet)?.height(), 1);
        Ok(())
    }
}
