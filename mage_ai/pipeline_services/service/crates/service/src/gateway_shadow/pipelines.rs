//! Pipeline names and configs read from the project files.

use super::{BTreeMap, Mutex, PathBuf, Value};

/// `Pipeline.get_all_pipelines`: the folders of pipelines/ that hold a metadata.yaml, in the
/// order the directory lists them.
pub(crate) fn pipeline_names(repo_path: &std::path::Path) -> Vec<Value> {
    std::fs::read_dir(repo_path.join("pipelines"))
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .filter(|e| e.path().join("metadata.yaml").is_file())
                .map(|e| Value::String(e.file_name().to_string_lossy().into_owned()))
                .collect()
        })
        .unwrap_or_default()
}

/// What the runs list reads of a pipeline's metadata.yaml.
#[derive(Clone)]
pub(crate) struct PipelineConfig {
    /// `PipelineRun.pipeline_tags`: the tags, or null without them.
    pub(crate) tags: Value,
    /// `PipelineRun.pipeline_type`: the type, python when the file names none.
    pub(crate) kind: Value,
    /// The uuids of `blocks`, in order (`Pipeline.blocks_by_uuid`); None when the file does
    /// not read as YAML, which Pipeline.get fails on.
    pub(crate) blocks: Option<Vec<String>>,
    /// An execution framework, which builds the blocks itself.
    pub(crate) execution_framework: bool,
}

/// The pipeline's config, None when its folder is gone (Pipeline.get with `check_if_exists`,
/// then null tags and type). Read again only when the file changed: a runs page lists
/// thirty runs a few times a minute, mostly of the same pipelines.
pub(crate) fn pipeline_config(repo_path: &std::path::Path, uuid: &str) -> Option<PipelineConfig> {
    type Cache = BTreeMap<PathBuf, (std::time::SystemTime, PipelineConfig)>;
    static CONFIGS: std::sync::LazyLock<Mutex<Cache>> =
        std::sync::LazyLock::new(|| Mutex::new(BTreeMap::new()));
    let path = repo_path.join("pipelines").join(uuid).join("metadata.yaml");
    let modified = std::fs::metadata(&path).and_then(|m| m.modified()).ok()?;
    if let Some((at, config)) = CONFIGS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&path)
        && *at == modified
    {
        return Some(config.clone());
    }
    let config = read_pipeline_config(&path);
    CONFIGS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(path, (modified, config.clone()));
    Some(config)
}

pub(crate) fn read_pipeline_config(path: &std::path::Path) -> PipelineConfig {
    let unread = PipelineConfig {
        tags: Value::Null,
        kind: Value::String("python".into()),
        blocks: None,
        execution_framework: false,
    };
    let Ok(text) = std::fs::read_to_string(path) else {
        return unread;
    };
    let Ok(documents) = yaml_rust2::YamlLoader::load_from_str(&text) else {
        return unread;
    };
    let Some(doc) = documents.first() else {
        return unread;
    };
    let tags = match &doc["tags"] {
        yaml_rust2::Yaml::Array(items) => Value::Array(items.iter().map(yaml_value).collect()),
        yaml_rust2::Yaml::BadValue | yaml_rust2::Yaml::Null => Value::Null,
        other => yaml_value(other),
    };
    let kind = match &doc["type"] {
        yaml_rust2::Yaml::String(kind) if !kind.is_empty() => Value::String(kind.clone()),
        _ => Value::String("python".into()),
    };
    let blocks = match &doc["blocks"] {
        yaml_rust2::Yaml::Array(items) => items
            .iter()
            .map(|b| b["uuid"].as_str().map(str::to_string))
            .collect::<Option<Vec<_>>>(),
        yaml_rust2::Yaml::BadValue | yaml_rust2::Yaml::Null => Some(Vec::new()),
        _ => None,
    };
    let execution_framework = !matches!(
        &doc["execution_framework"],
        yaml_rust2::Yaml::BadValue | yaml_rust2::Yaml::Null
    );
    PipelineConfig {
        tags,
        kind,
        blocks,
        execution_framework,
    }
}

/// `PipelineRun.pipeline_tags`: the config's tags (null without the key), and an empty list
/// for a pipeline whose metadata.yaml is gone, as `Pipeline.get_config` gives None and the
/// property []. Null there made the runs list differ for runs of deleted pipelines.
pub(crate) fn tags_of(config: Option<&PipelineConfig>) -> Value {
    config.map_or_else(|| Value::Array(Vec::new()), |c| c.tags.clone())
}

/// The tags alone, as the tests read them.
#[cfg(test)]
pub(crate) fn pipeline_tags(repo_path: &std::path::Path, uuid: &str) -> Value {
    tags_of(pipeline_config(repo_path, uuid).as_ref())
}

pub(crate) fn yaml_value(yaml: &yaml_rust2::Yaml) -> Value {
    use yaml_rust2::Yaml;
    match yaml {
        Yaml::String(s) => Value::String(s.clone()),
        Yaml::Integer(i) => Value::from(*i),
        Yaml::Real(r) => r.parse::<f64>().map_or(Value::Null, Value::from),
        Yaml::Boolean(b) => Value::Bool(*b),
        Yaml::Array(items) => Value::Array(items.iter().map(yaml_value).collect()),
        _ => Value::Null,
    }
}
