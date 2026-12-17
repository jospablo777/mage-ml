//! A project's paths and its metadata database, resolved as `MageML` resolves them
//! (`mage_ai/settings/repo.py` `get_variables_dir`, `mage_ai/orchestration/db`/__init__.py). When
//! that needs Python (a templated `variables_dir`, database secrets in a cloud vault, the
//! project platform), the answer is `NeedsPython` and the command goes to the Python CLI.

use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Database {
    Sqlite(PathBuf),
    Postgres(String),
}

#[derive(Debug)]
pub struct Project {
    /// The real folder, links resolved, as `MageML` takes a project's path since 0.9.3
    /// (L-048: a project opened through a link is its real folder; macOS /var is
    /// /private/var).
    pub path: PathBuf,
    /// As given, made absolute: rows stored before 0.9.3 may carry this form.
    pub given: PathBuf,
    pub database: Database,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ProjectError {
    NotFound(PathBuf),
    NeedsPython(String),
    Unsupported(String),
}

fn absolute(path: &Path) -> PathBuf {
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().unwrap_or_default().join(path)
    };
    // os.path.abspath: . and .. resolved, links kept.
    let mut out = PathBuf::new();
    for part in joined.components() {
        match part {
            std::path::Component::ParentDir => {
                out.pop();
            }
            std::path::Component::CurDir => {}
            other => out.push(other),
        }
    }
    out
}

fn home() -> PathBuf {
    std::env::var_os("HOME").map_or_else(|| PathBuf::from("/"), PathBuf::from)
}

fn expand_user(text: &str) -> PathBuf {
    if text == "~" {
        home()
    } else if let Some(rest) = text.strip_prefix("~/") {
        home().join(rest)
    } else {
        PathBuf::from(text)
    }
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

/// `variables_dir` of metadata.yaml, when set.
fn metadata_variables_dir(project: &Path) -> Result<Option<String>, ProjectError> {
    let Ok(text) = std::fs::read_to_string(project.join("metadata.yaml")) else {
        return Ok(None);
    };
    let documents = yaml_rust2::YamlLoader::load_from_str(&text)
        .map_err(|e| ProjectError::NeedsPython(format!("metadata.yaml: {e}")))?;
    let Some(document) = documents.first() else {
        return Ok(None);
    };
    match &document["variables_dir"] {
        yaml_rust2::Yaml::String(value) if !value.is_empty() => {
            if value.contains("{{") || value.contains("{%") {
                Err(ProjectError::NeedsPython(
                    "a templated variables_dir".into(),
                ))
            } else {
                Ok(Some(value.clone()))
            }
        }
        yaml_rust2::Yaml::BadValue | yaml_rust2::Yaml::Null | yaml_rust2::Yaml::String(_) => {
            Ok(None)
        }
        _ => Err(ProjectError::NeedsPython(
            "variables_dir is not text".into(),
        )),
    }
}

/// `get_variables_dir(repo_path)` for a project that is not on the project platform.
pub fn variables_dir(project: &Path) -> Result<PathBuf, ProjectError> {
    let configured = match env("MAGE_DATA_DIR") {
        Some(dir) => dir,
        None => metadata_variables_dir(project)?.unwrap_or_else(|| "~/.mage_data".to_string()),
    };
    if configured.starts_with("s3") || configured.starts_with("gs") {
        return Err(ProjectError::Unsupported(
            "a variables directory in object storage".into(),
        ));
    }
    let dir = expand_user(&configured);
    let name = project.file_name().unwrap_or_default();
    if dir.is_absolute() && dir != project {
        Ok(dir.join(name))
    } else {
        Ok(absolute(&project.join(dir)))
    }
}

/// The metadata database's URL, as `mage_ai.orchestration.db` picks it.
pub fn database(project: &Path) -> Result<Database, ProjectError> {
    if let Some(url) = env("MAGE_DATABASE_CONNECTION_URL") {
        return from_url(&url);
    }
    for name in ["AWS_DB_SECRETS_NAME", "AZURE_SECRET_DB_CONN_URL"] {
        if env(name).is_some() {
            return Err(ProjectError::NeedsPython(format!("{name} is set")));
        }
    }
    if let (Some(user), Some(password), Some(name)) =
        (env("DB_USER"), env("DB_PASS"), env("DB_NAME"))
    {
        let host = env("DB_HOST").unwrap_or_else(|| "127.0.0.1".into());
        let port = env("DB_PORT").unwrap_or_else(|| "5432".into());
        return Ok(Database::Postgres(format!(
            "postgresql://{user}:{password}@{host}:{port}/{name}"
        )));
    }
    // A checkout of MageML's source as the working folder: its development database.
    let cwd = std::env::current_dir().unwrap_or_default();
    if cwd
        .join("mage_ai")
        .join("orchestration")
        .join("db")
        .is_dir()
    {
        return Ok(Database::Sqlite(
            cwd.join("mage_ai/orchestration/db/mage-ai.db"),
        ));
    }
    Ok(Database::Sqlite(variables_dir(project)?.join("mage-ai.db")))
}

pub fn from_url(url: &str) -> Result<Database, ProjectError> {
    if let Some(rest) = url
        .strip_prefix("sqlite:///")
        .or_else(|| url.strip_prefix("sqlite+pysqlite:///"))
    {
        let path = PathBuf::from(rest);
        return Ok(Database::Sqlite(if path.is_absolute() {
            path
        } else {
            absolute(&path)
        }));
    }
    for prefix in [
        "postgresql+psycopg2://",
        "postgresql+psycopg://",
        "postgresql://",
        "postgres://",
    ] {
        if let Some(rest) = url.strip_prefix(prefix) {
            // %% in the query reads as %, as MageML's Python reads it: a docs page wrote the
            // options so, as alembic's config file needs.
            let rest = match rest.split_once('?') {
                Some((base, query)) => format!("{base}?{}", query.replace("%%", "%")),
                None => rest.to_string(),
            };
            return Ok(Database::Postgres(format!("postgresql://{rest}")));
        }
    }
    let scheme = url.split("://").next().unwrap_or(url);
    Err(ProjectError::Unsupported(format!(
        "a {scheme} metadata database"
    )))
}

impl Project {
    pub fn open(given: &str) -> Result<Project, ProjectError> {
        let path = absolute(Path::new(given));
        if !path.is_dir() {
            return Err(ProjectError::NotFound(path));
        }
        // The project platform keeps several projects under one root (settings.yaml).
        if path.join("settings.yaml").is_file() {
            return Err(ProjectError::NeedsPython("the project platform".into()));
        }
        let real = std::fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
        let database = database(&real)?;
        Ok(Project {
            path: real,
            given: path,
            database,
        })
    }

    /// The forms of the project's path its rows carry (`repo_path_forms`).
    pub fn path_forms(&self) -> Vec<String> {
        let mut forms = vec![self.path.to_string_lossy().to_string()];
        let given = self.given.to_string_lossy().to_string();
        if !forms.contains(&given) {
            forms.push(given);
        }
        forms
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls() {
        assert_eq!(
            from_url("sqlite:////tmp/x/mage-ai.db").unwrap(),
            Database::Sqlite(PathBuf::from("/tmp/x/mage-ai.db"))
        );
        assert_eq!(
            from_url("postgresql+psycopg2://u:p@h:5432/d").unwrap(),
            Database::Postgres("postgresql://u:p@h:5432/d".into())
        );
        // The docs' doubled percent signs (configuring-production-settings).
        assert_eq!(
            from_url("postgresql+psycopg2://u:p@h/d?options=-c%%20search_path%%3Dmage").unwrap(),
            Database::Postgres("postgresql://u:p@h/d?options=-c%20search_path%3Dmage".into())
        );
        assert!(matches!(
            from_url("mysql://u@h/d"),
            Err(ProjectError::Unsupported(_))
        ));
    }

    #[test]
    fn absolute_resolves_dots_but_not_links() {
        let path = absolute(Path::new("/a/b/../c/./d"));
        assert_eq!(path, PathBuf::from("/a/c/d"));
    }
}
