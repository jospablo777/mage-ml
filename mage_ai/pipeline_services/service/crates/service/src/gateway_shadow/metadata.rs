//! The metadata database the gateway reads: SQLite or PostgreSQL.

use super::PathBuf;

/// MageML's metadata database: the SQLite file or PostgreSQL URL of the server's
/// `db_connection_url`.
#[derive(Clone)]
pub enum Metadata {
    Sqlite(PathBuf),
    Postgres(std::sync::Arc<Pg>),
}

impl std::fmt::Debug for Metadata {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Metadata::Sqlite(path) => write!(f, "Sqlite({})", path.display()),
            // Never the password.
            Metadata::Postgres(pg) => write!(f, "Postgres({})", redact_url(&pg.url)),
        }
    }
}

/// One PostgreSQL connection for the shadow reads, opened on the first and opened again
/// after an error: the run page asks every few seconds, and each new connection is a
/// server process.
pub struct Pg {
    url: String,
    client: tokio::sync::Mutex<Option<std::sync::Arc<tokio_postgres::Client>>>,
}

impl Pg {
    pub(crate) async fn client(&self) -> Result<std::sync::Arc<tokio_postgres::Client>, String> {
        let mut client = self.client.lock().await;
        if let Some(open) = client.as_ref().filter(|c| !c.is_closed()) {
            return Ok(open.clone());
        }
        let open = std::sync::Arc::new(mage_pg::connect_url(&self.url, "mageml-gateway").await?);
        *client = Some(open.clone());
        Ok(open)
    }

    pub(crate) async fn forget(&self) {
        *self.client.lock().await = None;
    }
}

impl Metadata {
    pub fn parse(url: &str) -> Result<Metadata, String> {
        // SQLAlchemy's form: sqlite:////absolute/path, or sqlite:///relative/path.
        if let Some(path) = url.strip_prefix("sqlite:///") {
            return Ok(Metadata::Sqlite(PathBuf::from(path)));
        }
        if url.starts_with("postgresql://") || url.starts_with("postgres://") {
            return Ok(Metadata::Postgres(std::sync::Arc::new(Pg {
                url: url.to_string(),
                client: tokio::sync::Mutex::new(None),
            })));
        }
        Err(format!(
            "The metadata database {} is neither sqlite:/// nor postgresql://.",
            redact_url(url)
        ))
    }
}

pub(crate) fn redact_url(url: &str) -> String {
    match (url.find("://"), url.rfind('@')) {
        (Some(scheme), Some(at)) if at > scheme => {
            format!("{}://...@{}", &url[..scheme], &url[at + 1..])
        }
        _ => url.to_string(),
    }
}
