//! `mage pipelines`: a project's pipelines from their metadata.yaml, natively (CLI4).
//! list (with their triggers and last run), show (the blocks), graph (the blocks as a
//! diagram in layers, colored by type, or by the last run's statuses with --status) and
//! validate (unknown upstream blocks, cycles, missing block files, each with its fix).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use serde::Serialize;
use yaml_rust2::Yaml;

use crate::args::Args;
use crate::db::{self, Connection, text_column};
use crate::project::Project;
use crate::style;
use crate::{Outcome, fail};

#[derive(Debug, Serialize, Clone)]
pub struct Block {
    pub uuid: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub language: String,
    pub upstream: Vec<String>,
    pub dynamic: bool,
}

#[derive(Debug, Serialize, Clone)]
pub struct Pipeline {
    pub uuid: String,
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub description: Option<String>,
    pub blocks: Vec<Block>,
}

fn text(value: &Yaml) -> Option<String> {
    match value {
        Yaml::String(s) => Some(s.clone()),
        Yaml::Integer(i) => Some(i.to_string()),
        Yaml::Real(r) => Some(r.clone()),
        Yaml::Boolean(b) => Some(b.to_string()),
        _ => None,
    }
}

pub fn read(project: &Path, uuid: &str) -> Result<Pipeline, String> {
    let path = project.join("pipelines").join(uuid).join("metadata.yaml");
    let content = std::fs::read_to_string(&path)
        .map_err(|_| format!("pipelines/{uuid}/metadata.yaml is missing"))?;
    let documents = yaml_rust2::YamlLoader::load_from_str(&content)
        .map_err(|e| format!("pipelines/{uuid}/metadata.yaml is not YAML: {e}"))?;
    let document = documents.first().cloned().unwrap_or(Yaml::Null);
    let blocks = document["blocks"]
        .as_vec()
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    let uuid = text(&item["uuid"]).or_else(|| text(&item["name"]))?;
                    Some(Block {
                        uuid,
                        kind: text(&item["type"]).unwrap_or_default(),
                        language: text(&item["language"]).unwrap_or_else(|| "python".into()),
                        upstream: item["upstream_blocks"]
                            .as_vec()
                            .map(|u| u.iter().filter_map(text).collect())
                            .unwrap_or_default(),
                        dynamic: item["configuration"]["dynamic"].as_bool().unwrap_or(false),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(Pipeline {
        uuid: uuid.to_string(),
        name: text(&document["name"]).unwrap_or_else(|| uuid.to_string()),
        kind: text(&document["type"]).unwrap_or_else(|| "python".into()),
        description: text(&document["description"]).filter(|d| !d.is_empty()),
        blocks,
    })
}

pub fn uuids(project: &Path) -> Vec<String> {
    let mut found: Vec<String> = std::fs::read_dir(project.join("pipelines"))
        .map(|entries| {
            entries
                .filter_map(std::result::Result::ok)
                .filter(|e| e.path().join("metadata.yaml").is_file())
                .map(|e| e.file_name().to_string_lossy().to_string())
                .collect()
        })
        .unwrap_or_default();
    found.sort();
    found
}

/// The layer of `uuid` (see `layers()`); None in a cycle.
fn visit_depth(
    uuid: &str,
    by_uuid: &HashMap<&str, &Block>,
    depth: &mut HashMap<String, usize>,
    visiting: &mut HashSet<String>,
) -> Option<usize> {
    if let Some(found) = depth.get(uuid) {
        return Some(*found);
    }
    if !visiting.insert(uuid.to_string()) {
        return None;
    }
    let block = by_uuid.get(uuid)?;
    let mut deepest = 0;
    for up in &block.upstream {
        if by_uuid.contains_key(up.as_str()) {
            deepest = deepest.max(visit_depth(up, by_uuid, depth, visiting)? + 1);
        }
    }
    visiting.remove(uuid);
    depth.insert(uuid.to_string(), deepest);
    Some(deepest)
}

/// Each block's layer: 0 for blocks without upstream ones, else one more than the deepest
/// upstream block. Blocks in a cycle, or below one, get none.
pub fn layers(pipeline: &Pipeline) -> HashMap<String, usize> {
    let by_uuid: HashMap<&str, &Block> = pipeline
        .blocks
        .iter()
        .map(|b| (b.uuid.as_str(), b))
        .collect();
    let mut depth: HashMap<String, usize> = HashMap::new();
    for block in &pipeline.blocks {
        let mut visiting = HashSet::new();
        visit_depth(&block.uuid, &by_uuid, &mut depth, &mut visiting);
    }
    depth
}

/// The problems of a pipeline, each with its fix.
pub fn problems(project: &Path, pipeline: &Pipeline) -> Vec<(String, String)> {
    let mut found = Vec::new();
    let names: HashSet<&str> = pipeline.blocks.iter().map(|b| b.uuid.as_str()).collect();
    let mut seen = HashSet::new();
    for block in &pipeline.blocks {
        if !seen.insert(block.uuid.as_str()) {
            found.push((
                format!("block {} is listed twice", block.uuid),
                "Keep one entry in metadata.yaml.".into(),
            ));
        }
        for up in &block.upstream {
            if !names.contains(up.as_str()) {
                found.push((
                    format!(
                        "{} waits for {up}, which is not a block of the pipeline",
                        block.uuid
                    ),
                    format!("Add {up} to the pipeline or remove it from upstream_blocks."),
                ));
            }
        }
        if !BLOCK_TYPES.contains(&block.kind.as_str()) {
            found.push((
                format!(
                    "{} has the type {:?}, which MageML does not know",
                    block.uuid, block.kind
                ),
                format!("Set type to one of: {}.", BLOCK_TYPES.join(", ")),
            ));
        }
        if !LANGUAGES.contains(&block.language.as_str()) {
            found.push((
                format!(
                    "{} has the language {:?}, which MageML does not know",
                    block.uuid, block.language
                ),
                format!("Set language to one of: {}.", LANGUAGES.join(", ")),
            ));
        }
        match block_file(project, block) {
            Some(path) if !path.is_file() => found.push((
                format!(
                    "{}'s file {} is missing",
                    block.uuid,
                    relative(project, &path)
                ),
                "Restore the file, or delete the block in the editor.".into(),
            )),
            Some(path) => {
                if let Some(problem) = missing_decorator(project, block, &path) {
                    found.push(problem);
                }
            }
            None => {}
        }
    }
    let depth = layers(pipeline);
    let cyclic: Vec<&str> = pipeline
        .blocks
        .iter()
        .filter(|b| !depth.contains_key(&b.uuid))
        .map(|b| b.uuid.as_str())
        .collect();
    if !cyclic.is_empty() {
        found.push((
            format!("blocks in a cycle, or after one: {}", cyclic.join(", ")),
            "A block cannot wait for itself through others: remove one upstream link.".into(),
        ));
    }
    found
}

/// The block types `MageML` runs (`BlockType` in `mage_ai/data_preparation/models/constants.py`).
const BLOCK_TYPES: &[&str] = &[
    "callback",
    "chart",
    "conditional",
    "custom",
    "data_exporter",
    "data_loader",
    "dbt",
    "dynamic_child",
    "extension",
    "global_data_product",
    "group",
    "hook",
    "markdown",
    "pipeline",
    "scratchpad",
    "sensor",
    "transformer",
];

/// The block languages (`BlockLanguage`).
const LANGUAGES: &[&str] = &["markdown", "python", "r", "rust", "sql", "yaml"];

/// The decorators that mark a block's function, by block type: a Python file without one
/// of its type's runs nothing. Stream and integration blocks have their own.
fn decorators(kind: &str) -> &'static [&'static str] {
    match kind {
        "data_loader" => &[
            "data_loader",
            "streaming_source",
            "data_integration_source",
            "data_source",
        ],
        "transformer" => &["transformer"],
        "data_exporter" => &[
            "data_exporter",
            "streaming_sink",
            "data_integration_destination",
        ],
        "sensor" => &["sensor"],
        "custom" => &["custom"],
        "conditional" => &["condition"],
        "callback" => &["callback", "on_success", "on_failure"],
        _ => &[],
    }
}

/// A problem when a Python or R block's file has no function marked for its type: a
/// Python `@data_loader`, an R `#* @data_loader` comment or `data_loader(function...)`.
fn missing_decorator(project: &Path, block: &Block, path: &Path) -> Option<(String, String)> {
    let wanted = decorators(&block.kind);
    if wanted.is_empty() || !matches!(block.language.as_str(), "python" | "r") {
        return None;
    }
    let code = std::fs::read_to_string(path).ok()?;
    let marked = code.lines().any(|line| {
        let line = line.trim_start();
        wanted.iter().any(|name| {
            let after = |prefix: &str| {
                line.strip_prefix(prefix)
                    .and_then(|rest| rest.strip_prefix(name))
                    .is_some_and(|rest| {
                        !rest.starts_with(|c: char| c.is_alphanumeric() || c == '_')
                    })
            };
            match block.language.as_str() {
                "python" => after("@"),
                _ => {
                    after("#* @")
                        || line.contains(&format!("{name}(function"))
                        || line.contains(&format!("{name}(\\("))
                }
            }
        })
    });
    if marked {
        return None;
    }
    let example = match block.language.as_str() {
        "python" => format!("@{}", wanted[0]),
        _ => format!("#* @{}", wanted[0]),
    };
    Some((
        format!(
            "{}'s file {} has no function marked {example}",
            block.uuid,
            relative(project, path)
        ),
        format!("Mark the block's function with {example}; without it the block runs nothing."),
    ))
}

/// Python block files that don't parse, with the line and Python's message, read by one
/// Python process (the one `MageML` runs). None when Python can't be started.
fn python_syntax_errors(project: &Path, pipeline: &Pipeline) -> Option<Vec<(String, String)>> {
    let files: Vec<(String, PathBuf)> = pipeline
        .blocks
        .iter()
        .filter(|b| b.language == "python")
        .filter_map(|b| block_file(project, b).map(|p| (b.uuid.clone(), p)))
        .filter(|(_, p)| p.is_file())
        .collect();
    if files.is_empty() {
        return Some(Vec::new());
    }
    let script = "import ast, sys\n\
                  for path in sys.argv[1:]:\n\
                  \x20   try:\n\
                  \x20       ast.parse(open(path, encoding='utf-8').read(), path)\n\
                  \x20       print('')\n\
                  \x20   except SyntaxError as e:\n\
                  \x20       print(f'line {e.lineno}: {e.msg}')\n";
    let output = std::process::Command::new(crate::python::interpreter())
        .args(["-I", "-c", script])
        .args(files.iter().map(|(_, p)| p.as_os_str()))
        .output()
        .ok()
        .filter(|o| o.status.success())?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    Some(
        files
            .iter()
            .zip(stdout.lines())
            .filter(|(_, line)| !line.is_empty())
            .map(|((uuid, path), message)| {
                (
                    format!(
                        "{uuid}'s file {} does not parse: {message}",
                        relative(project, path)
                    ),
                    "Fix the syntax; the block fails before it runs.".into(),
                )
            })
            .collect(),
    )
}

fn relative(project: &Path, path: &Path) -> String {
    path.strip_prefix(project)
        .unwrap_or(path)
        .display()
        .to_string()
}

/// A block's code file, as the editor names it; None for kinds without one.
pub fn block_file(project: &Path, block: &Block) -> Option<PathBuf> {
    let folder = match block.kind.as_str() {
        "data_loader" => "data_loaders",
        "transformer" => "transformers",
        "data_exporter" => "data_exporters",
        "sensor" => "sensors",
        "custom" => "custom",
        "scratchpad" => "scratchpads",
        "markdown" => "markdowns",
        _ => return None,
    };
    let extension = match block.language.as_str() {
        "python" => "py",
        "sql" => "sql",
        "r" => "r",
        "rust" => "rs",
        "yaml" => "yaml",
        "markdown" => "md",
        _ => return None,
    };
    Some(
        project
            .join(folder)
            .join(format!("{}.{extension}", block.uuid)),
    )
}

fn kind_word(kind: &str) -> &'static str {
    // Colors by type, through the status palette: loaders blue-ish (inactive dim is
    // too faint), so a distinct code is used in graph().
    match kind {
        "data_loader" => "loader",
        "transformer" => "transformer",
        "data_exporter" => "exporter",
        "sensor" => "sensor",
        "custom" => "custom",
        "scratchpad" => "scratchpad",
        "markdown" => "markdown",
        "chart" => "chart",
        _ => "block",
    }
}

fn kind_color(kind: &str) -> &'static str {
    match kind {
        "data_loader" => "94",
        "transformer" => "95",
        "data_exporter" => "92",
        "sensor" => "93",
        _ => "96",
    }
}

fn paint(text: &str, code: &str) -> String {
    if style::color() {
        format!("\x1b[{code}m{text}\x1b[0m")
    } else {
        text.to_string()
    }
}

fn last_run_statuses(
    connection: &mut Connection,
    project: &Project,
    pipeline: &str,
) -> Option<(i64, String, HashMap<String, String>)> {
    let forms = project.path_forms();
    let id = text_column(connection, "r.id", false);
    let status = text_column(connection, "r.status", false);
    let rows = connection
        .query(
            &format!(
                "SELECT {id}, {status} FROM pipeline_run r LEFT JOIN pipeline_schedule s ON \
                 s.id = r.pipeline_schedule_id WHERE r.pipeline_uuid = ? AND \
                 (s.repo_path IN (?, ?) OR s.repo_path IS NULL) ORDER BY r.id DESC LIMIT 1"
            ),
            &[
                pipeline.to_string(),
                forms[0].clone(),
                forms.get(1).cloned().unwrap_or_else(|| forms[0].clone()),
            ],
        )
        .ok()?;
    let row = rows.first()?;
    let run_id: i64 = row.first().cloned().flatten()?.parse().ok()?;
    let run_status = row.get(1).cloned().flatten()?.to_lowercase();
    let block_status = text_column(connection, "status", false);
    let run_column = text_column(connection, "pipeline_run_id", false);
    let blocks = connection
        .query(
            &format!(
                "SELECT block_uuid, {block_status} FROM block_run WHERE {run_column} = ? \
                 ORDER BY id"
            ),
            &[run_id.to_string()],
        )
        .ok()?;
    let statuses = blocks
        .into_iter()
        .filter_map(|r| {
            Some((
                r.first().cloned().flatten()?,
                r.get(1).cloned().flatten()?.to_lowercase(),
            ))
        })
        .collect();
    Some((run_id, run_status, statuses))
}

/// Column widths of the diagram lines.
#[derive(Clone, Copy)]
struct Widths {
    name: usize,
    detail: usize,
    status: usize,
}

/// What a block is and runs in: `loader · python · dynamic`.
fn detail_of(block: &Block) -> String {
    let mut detail = format!("{} · {}", kind_word(&block.kind), block.language);
    if block.dynamic {
        detail.push_str(" · dynamic");
    }
    detail
}

/// One block of the diagram: layer, rail, status mark, name, detail, status and what it
/// waits for.
fn block_line(
    out: &mut String,
    block: &Block,
    label: &str,
    rail: &str,
    statuses: Option<&(i64, String, HashMap<String, String>)>,
    widths: Widths,
) {
    let Widths {
        name: name_width,
        status: status_width,
        ..
    } = widths;
    let (mark, mark_color) = match statuses.and_then(|s| s.2.get(&block.uuid)) {
        Some(status) => ("●", status.as_str()),
        None if statuses.is_some() => ("○", "inactive"),
        None => ("◆", ""),
    };
    let mark = if mark_color.is_empty() {
        paint(mark, kind_color(&block.kind))
    } else {
        style::status_as(mark, mark_color)
    };
    let detail = style::pad(&detail_of(block), widths.detail);
    let waits = if block.upstream.is_empty() {
        String::new()
    } else {
        format!("  ← {}", block.upstream.join(", "))
    };
    let status_text = statuses.and_then(|s| s.2.get(&block.uuid)).map_or_else(
        || {
            if statuses.is_some() {
                format!("  {}", " ".repeat(status_width))
            } else {
                String::new()
            }
        },
        |s| format!("  {}", style::status(&format!("{s:<status_width$}"))),
    );
    let _ = writeln!(
        out,
        "{} {} {} {:<name_width$}  {}{}{}",
        label,
        style::dim(rail),
        mark,
        block.uuid,
        style::dim(&detail),
        status_text,
        style::dim(&waits),
    );
}

/// The diagram: blocks in layers, each with the blocks it waits for.
pub fn graph_text(
    pipeline: &Pipeline,
    statuses: Option<&(i64, String, HashMap<String, String>)>,
) -> String {
    let depth = layers(pipeline);
    let mut by_layer: BTreeMap<usize, Vec<&Block>> = BTreeMap::new();
    let mut cyclic = Vec::new();
    for block in &pipeline.blocks {
        match depth.get(&block.uuid) {
            Some(layer) => by_layer.entry(*layer).or_default().push(block),
            None => cyclic.push(block),
        }
    }
    let name_width = pipeline
        .blocks
        .iter()
        .map(|b| b.uuid.chars().count())
        .max()
        .unwrap_or(0);
    let mut out = format!(
        "{}  {}\n\n",
        style::bold(&pipeline.uuid),
        style::dim(&format!(
            "{} · {} block{} · {} layer{}",
            pipeline.kind,
            pipeline.blocks.len(),
            if pipeline.blocks.len() == 1 { "" } else { "s" },
            by_layer.len(),
            if by_layer.len() == 1 { "" } else { "s" },
        ))
    );
    if pipeline.blocks.is_empty() {
        out.push_str("  No blocks yet: add them in the editor.\n");
        return out;
    }
    let widths = Widths {
        name: name_width,
        detail: pipeline
            .blocks
            .iter()
            .map(|b| detail_of(b).chars().count())
            .max()
            .unwrap_or(0),
        status: statuses.map_or(0, |s| s.2.values().map(String::len).max().unwrap_or(0)),
    };
    let count = by_layer.len();
    for (index, (layer, blocks)) in by_layer.iter().enumerate() {
        for (position, block) in blocks.iter().enumerate() {
            let rail = match (index, position) {
                (0, 0) if count == 1 => "─",
                (0, 0) => "┬",
                (i, 0) if i + 1 == count => "┴",
                (_, 0) => "┼",
                _ => "│",
            };
            let label = if position == 0 {
                format!("{:>3}", layer + 1)
            } else {
                "   ".into()
            };
            block_line(&mut out, block, &style::dim(&label), rail, statuses, widths);
        }
        if index + 1 < count {
            let _ = writeln!(out, "    {}", style::dim("│"));
        }
    }
    if !cyclic.is_empty() {
        let names: Vec<&str> = cyclic.iter().map(|b| b.uuid.as_str()).collect();
        let _ = write!(
            out,
            "\n  {} In a cycle, not drawn: {} (mage pipelines validate)\n",
            style::status_as("✖", "failed"),
            names.join(", ")
        );
    }
    if let Some((run, status, _)) = statuses {
        let _ = write!(
            out,
            "\n  {}\n",
            style::dim(&format!(
                "Statuses of run {run} ({status}); ○ did not run in it."
            ))
        );
    }
    out
}

fn open_pipeline(args: &Args, command: &str) -> Result<(Project, Pipeline), Outcome> {
    if args.positional_count() != 2 {
        return Err(Outcome::Python("the arguments".into()));
    }
    let project = crate::open_project(args.positional(0))?;
    let uuid = args.positional(1);
    match read(&project.path, uuid) {
        Ok(pipeline) => Ok((project, pipeline)),
        Err(error) => {
            let names = uuids(&project.path);
            let close = style::close_names(uuid, &names);
            let suggestion = if close.is_empty() {
                format!(" mage pipelines list {} shows them.", args.positional(0))
            } else {
                format!(" Did you mean: {}?", close.join(", "))
            };
            let _ = command;
            Err(fail(
                4,
                &format!("No pipeline {uuid}: {error}.{suggestion}"),
            ))
        }
    }
}

pub fn graph(args: &Args) -> Result<String, Outcome> {
    let (project, pipeline) = open_pipeline(args, "pipelines graph")?;
    let statuses = if args.flag("--status") {
        db::connect(&project.database)
            .ok()
            .and_then(|mut c| last_run_statuses(&mut c, &project, &pipeline.uuid))
    } else {
        None
    };
    if args.flag("--json") {
        let depth = layers(&pipeline);
        let blocks: Vec<serde_json::Value> = pipeline
            .blocks
            .iter()
            .map(|b| {
                serde_json::json!({
                    "uuid": b.uuid, "type": b.kind, "language": b.language,
                    "upstream": b.upstream, "layer": depth.get(&b.uuid).map(|d| d + 1),
                    "status": statuses.as_ref().and_then(|s| s.2.get(&b.uuid)),
                })
            })
            .collect();
        return Ok(serde_json::to_string_pretty(&serde_json::json!({
            "pipeline": pipeline.uuid, "blocks": blocks,
        }))
        .expect("graph serializes")
            + "\n");
    }
    Ok(graph_text(&pipeline, statuses.as_ref()))
}

/// Every pipeline of the project, a line for each, for CI: exit 1 when one has a problem.
fn validate_all(project: &Project) -> Outcome {
    let names = uuids(&project.path);
    if names.is_empty() {
        crate::print("The project has no pipelines.\n");
        return Outcome::Exit(0);
    }
    let width = names.iter().map(|n| n.chars().count()).max().unwrap_or(0);
    let mut out = String::new();
    let mut invalid = 0;
    for uuid in &names {
        let (blocks, found) = match read(&project.path, uuid) {
            Ok(pipeline) => {
                let mut found = problems(&project.path, &pipeline);
                found.extend(python_syntax_errors(&project.path, &pipeline).unwrap_or_default());
                (pipeline.blocks.len(), found)
            }
            Err(error) => (
                0,
                vec![(error, format!("Fix pipelines/{uuid}/metadata.yaml."))],
            ),
        };
        let (mark, state) = if found.is_empty() {
            ("✔", "completed")
        } else {
            invalid += 1;
            ("✖", "failed")
        };
        let summary = match found.len() {
            0 if blocks == 1 => "1 block".to_string(),
            0 => format!("{blocks} blocks"),
            1 => "1 problem".to_string(),
            n => format!("{n} problems"),
        };
        let _ = writeln!(
            out,
            "{} {uuid:<width$}  {summary}",
            style::status_as(mark, state)
        );
        for (problem, fix) in &found {
            let _ = write!(
                out,
                "  • {problem}\n    {}\n",
                style::dim(&format!("→ {fix}"))
            );
        }
    }
    let total = names.len();
    let _ = if invalid == 0 {
        let valid = if total == 1 {
            "1 pipeline, valid.".to_string()
        } else {
            format!("{total} pipelines, all valid.")
        };
        writeln!(out, "\n{valid}")
    } else {
        writeln!(out, "\nPipelines with problems: {invalid} of {total}.")
    };
    crate::print(&out);
    Outcome::Exit(i32::from(invalid > 0))
}

pub fn validate(args: &Args) -> Result<String, Outcome> {
    if args.positional_count() < 2 {
        let given = match args.positional(0) {
            "" => ".",
            given => given,
        };
        return Err(validate_all(&crate::open_project(given)?));
    }
    let (project, pipeline) = open_pipeline(args, "pipelines validate")?;
    let mut found = problems(&project.path, &pipeline);
    let parsed = python_syntax_errors(&project.path, &pipeline);
    if let Some(errors) = &parsed {
        found.extend(errors.iter().cloned());
    }
    if found.is_empty() {
        crate::print(&format!(
            "{} {} is valid: {} blocks, every upstream block found, no cycle, every file \
             there{}.\n",
            style::status_as("✔", "completed"),
            pipeline.uuid,
            pipeline.blocks.len(),
            if parsed.is_some() {
                ", every Python file parses"
            } else {
                " (Python files not parsed: Python did not start)"
            }
        ));
        return Err(Outcome::Exit(0));
    }
    let mut out = format!(
        "{} {}: {} problem{}\n",
        style::status_as("✖", "failed"),
        pipeline.uuid,
        found.len(),
        if found.len() == 1 { "" } else { "s" }
    );
    for (problem, fix) in &found {
        let _ = write!(
            out,
            "  • {problem}\n    {}\n",
            style::dim(&format!("→ {fix}"))
        );
    }
    crate::print(&out);
    Err(Outcome::Exit(1))
}

/// A YAML value as JSON: global variables are shown as they are typed.
fn yaml_json(value: &Yaml) -> serde_json::Value {
    match value {
        Yaml::String(s) => serde_json::Value::String(s.clone()),
        Yaml::Integer(i) => serde_json::Value::from(*i),
        Yaml::Real(r) => r
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map_or_else(
                || serde_json::Value::String(r.clone()),
                serde_json::Value::Number,
            ),
        Yaml::Boolean(b) => serde_json::Value::Bool(*b),
        Yaml::Array(items) => serde_json::Value::Array(items.iter().map(yaml_json).collect()),
        Yaml::Hash(map) => serde_json::Value::Object(
            map.iter()
                .filter_map(|(k, v)| text(k).map(|k| (k, yaml_json(v))))
                .collect(),
        ),
        _ => serde_json::Value::Null,
    }
}

/// A pipeline's global variables, from its metadata.yaml.
fn global_variables(project: &Path, uuid: &str) -> BTreeMap<String, serde_json::Value> {
    let path = project.join("pipelines").join(uuid).join("metadata.yaml");
    let Ok(source) = std::fs::read_to_string(path) else {
        return BTreeMap::new();
    };
    let Ok(documents) = yaml_rust2::YamlLoader::load_from_str(&source) else {
        return BTreeMap::new();
    };
    documents
        .first()
        .and_then(|d| d["variables"].as_hash())
        .map(|map| {
            map.iter()
                .filter_map(|(k, v)| text(k).map(|k| (k, yaml_json(v))))
                .collect()
        })
        .unwrap_or_default()
}

/// Where a setting in effect comes from.
#[derive(Debug, Serialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Source {
    Default,
    Project,
    Pipeline,
    Block,
}

impl Source {
    fn label(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Project => "project",
            Self::Pipeline => "pipeline",
            Self::Block => "block",
        }
    }
}

#[derive(Debug, Serialize, Clone, PartialEq)]
struct Setting {
    value: serde_json::Value,
    from: Source,
}

/// A block's own settings: its retries over the pipeline's, its timeout and executor.
#[derive(Debug, Serialize, Default, PartialEq)]
struct BlockSettings {
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    retry_config: BTreeMap<String, Setting>,
    #[serde(skip_serializing_if = "Option::is_none")]
    timeout: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    executor_type: Option<serde_json::Value>,
}

/// The settings a pipeline's runs use, with where each comes from: retries resolve key by
/// key from `MageML`'s defaults, the project's metadata.yaml, the pipeline's, then a
/// block's own (a blank value inherits), as the block executor resolves them.
#[derive(Debug, Serialize, PartialEq)]
struct Settings {
    retry_config: BTreeMap<String, Setting>,
    concurrency_config: BTreeMap<String, Setting>,
    executor_type: Setting,
    blocks: BTreeMap<String, BlockSettings>,
}

const RETRY_KEYS: [&str; 4] = ["retries", "delay", "max_delay", "exponential_backoff"];

/// `MageML`'s retry defaults (`RetryConfig` in `mage_ai/data_preparation/shared/retry.py`).
fn retry_default(key: &str) -> serde_json::Value {
    match key {
        "retries" => 0.into(),
        "delay" => 5.into(),
        "max_delay" => 60.into(),
        _ => true.into(),
    }
}

fn yaml_document(path: &Path) -> Yaml {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|source| yaml_rust2::YamlLoader::load_from_str(&source).ok())
        .and_then(|documents| documents.into_iter().next())
        .unwrap_or(Yaml::Null)
}

/// A null or blank value: it inherits the value before it.
fn is_blank(value: &Yaml) -> bool {
    matches!(value, Yaml::Null | Yaml::BadValue)
        || value.as_str().is_some_and(|s| s.trim().is_empty())
}

/// The keys of a YAML mapping that are set.
fn set_values(map: &Yaml) -> Vec<(String, serde_json::Value)> {
    let Some(hash) = map.as_hash() else {
        return Vec::new();
    };
    hash.iter()
        .filter(|(_, value)| !is_blank(value))
        .filter_map(|(key, value)| Some((text(key)?, yaml_json(value))))
        .collect()
}

fn settings(project: &Path, uuid: &str) -> Settings {
    let project_document = yaml_document(&project.join("metadata.yaml"));
    let document = yaml_document(&project.join("pipelines").join(uuid).join("metadata.yaml"));
    let mut retry_config: BTreeMap<String, Setting> = RETRY_KEYS
        .iter()
        .map(|key| {
            let setting = Setting {
                value: retry_default(key),
                from: Source::Default,
            };
            ((*key).to_string(), setting)
        })
        .collect();
    for (config, from) in [
        (&project_document["retry_config"], Source::Project),
        (&document["retry_config"], Source::Pipeline),
    ] {
        for (key, value) in set_values(config) {
            retry_config.insert(key, Setting { value, from });
        }
    }
    let concurrency_config = set_values(&document["concurrency_config"])
        .into_iter()
        .map(|(key, value)| {
            (
                key,
                Setting {
                    value,
                    from: Source::Pipeline,
                },
            )
        })
        .collect();
    let executor_type = match text(&document["executor_type"]).filter(|e| !e.is_empty()) {
        Some(executor) => Setting {
            value: executor.into(),
            from: Source::Pipeline,
        },
        None => Setting {
            value: "local_python".into(),
            from: Source::Default,
        },
    };
    let blocks = document["blocks"]
        .as_vec()
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    let uuid = text(&item["uuid"])?;
                    let own = BlockSettings {
                        retry_config: set_values(&item["retry_config"])
                            .into_iter()
                            .map(|(key, value)| {
                                (
                                    key,
                                    Setting {
                                        value,
                                        from: Source::Block,
                                    },
                                )
                            })
                            .collect(),
                        timeout: (!is_blank(&item["timeout"])).then(|| yaml_json(&item["timeout"])),
                        executor_type: text(&item["executor_type"])
                            .filter(|e| !e.is_empty())
                            .map(Into::into),
                    };
                    (own != BlockSettings::default()).then_some((uuid, own))
                })
                .collect()
        })
        .unwrap_or_default();
    Settings {
        retry_config,
        concurrency_config,
        executor_type,
        blocks,
    }
}

fn settings_text(settings: &Settings) -> String {
    let mut lines: Vec<Vec<String>> = settings
        .retry_config
        .iter()
        .chain(&settings.concurrency_config)
        .map(|(key, setting)| {
            vec![
                key.clone(),
                shown(&setting.value),
                setting.from.label().to_string(),
            ]
        })
        .collect();
    lines.push(vec![
        "executor_type".into(),
        shown(&settings.executor_type.value),
        settings.executor_type.from.label().into(),
    ]);
    let mut out = String::new();
    for line in &lines {
        let _ = writeln!(out, "  {:<32} {:<14} {}", line[0], line[1], line[2]);
    }
    for (uuid, own) in &settings.blocks {
        let mut parts: Vec<String> = own
            .retry_config
            .iter()
            .map(|(key, setting)| format!("{key} {}", shown(&setting.value)))
            .collect();
        if let Some(timeout) = &own.timeout {
            parts.push(format!("timeout {} s", shown(timeout)));
        }
        if let Some(executor) = &own.executor_type {
            parts.push(format!("executor_type {}", shown(executor)));
        }
        let _ = writeln!(out, "  {uuid}: {}", parts.join(", "));
    }
    out
}

/// A variable's value as `mage variables list` shows it: text as it is, the rest as JSON.
fn shown(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// The pipeline's blocks, each with its type, language and the blocks it waits for.
fn blocks_table(pipeline: &Pipeline) -> String {
    let headers = ["BLOCK", "TYPE", "LANGUAGE", "UPSTREAM"];
    let lines: Vec<Vec<String>> = pipeline
        .blocks
        .iter()
        .map(|b| {
            vec![
                b.uuid.clone(),
                b.kind.clone(),
                b.language.clone(),
                if b.upstream.is_empty() {
                    "-".into()
                } else {
                    b.upstream.join(", ")
                },
            ]
        })
        .collect();
    let widths: Vec<usize> = headers
        .iter()
        .enumerate()
        .map(|(i, h)| {
            lines
                .iter()
                .map(|l| l[i].chars().count())
                .chain([h.len()])
                .max()
                .unwrap_or(0)
        })
        .collect();
    crate::triggers::out_table(&headers, lines, &widths, &[])
}

/// `mage pipelines show`: the pipeline's blocks, global variables, triggers and last runs,
/// and where the editor opens it.
pub fn show(args: &Args) -> Result<String, Outcome> {
    let (project, pipeline) = open_pipeline(args, "pipelines show")?;
    let port: u16 = match args.value("--port") {
        None => 6789,
        Some(text) => text
            .parse()
            .map_err(|_| fail(2, &format!("--port is a port number, not {text}.")))?,
    };
    let editor = format!("http://localhost:{port}/pipelines/{}/edit", pipeline.uuid);
    let variables = global_variables(&project.path, &pipeline.uuid);
    let mut connection = db::connect(&project.database).ok();
    let filters = crate::triggers::Filters {
        pipeline: Some(pipeline.uuid.clone()),
        status: None,
        kind: None,
        key: None,
    };
    let triggers = match connection.as_mut() {
        Some(c) => crate::triggers::select(c, &project, &filters, chrono::Utc::now())?,
        None => Vec::new(),
    };
    let runs = match connection.as_mut() {
        Some(c) => crate::runs::recent(c, &project, &pipeline.uuid, 5)?,
        None => Vec::new(),
    };
    let settings = settings(&project.path, &pipeline.uuid);
    if args.flag("--json") {
        return Ok(serde_json::to_string_pretty(&serde_json::json!({
            "pipeline": pipeline, "editor": editor, "variables": variables,
            "settings": settings, "triggers": triggers, "runs": runs,
        }))
        .expect("the pipeline serializes")
            + "\n");
    }
    let mut out = format!(
        "{} ({}, {} block{})\n",
        style::bold(&pipeline.uuid),
        pipeline.kind,
        pipeline.blocks.len(),
        if pipeline.blocks.len() == 1 { "" } else { "s" }
    );
    if let Some(description) = pipeline.description.as_deref().filter(|d| !d.is_empty()) {
        let _ = writeln!(out, "{description}");
    }
    let _ = writeln!(out, "Editor: {editor}");
    let _ = write!(out, "\n{}", blocks_table(&pipeline));
    let _ = writeln!(
        out,
        "\n{}",
        style::bold("Settings (in effect, and where each is set)")
    );
    out.push_str(&settings_text(&settings));
    let _ = writeln!(out, "\n{}", style::bold("Global variables"));
    if variables.is_empty() {
        let _ = writeln!(out, "  none");
    }
    for (name, value) in &variables {
        let _ = writeln!(out, "  {name} = {}", shown(value));
    }
    let _ = writeln!(out, "\n{}", style::bold("Triggers"));
    if triggers.is_empty() {
        let _ = writeln!(out, "  none");
    } else {
        out.push_str(&crate::triggers::table(&triggers, true));
    }
    let _ = writeln!(out, "\n{}", style::bold("Last runs"));
    if runs.is_empty() {
        let _ = writeln!(out, "  never ran");
    } else {
        out.push_str(&crate::runs::runs_table(&runs, true));
    }
    style::hint(&format!(
        "mage pipelines graph {project} {uuid} draws it; mage health {project} {uuid} shows \
         how it runs.",
        project = args.positional(0),
        uuid = pipeline.uuid
    ));
    Ok(out)
}

#[derive(Serialize)]
struct Listed {
    pipeline: String,
    #[serde(rename = "type")]
    kind: String,
    blocks: usize,
    triggers_active: i64,
    triggers: i64,
    last_run: Option<serde_json::Value>,
    error: Option<String>,
}

fn trigger_counts(connection: &mut Connection, project: &Project) -> HashMap<String, (i64, i64)> {
    let status = text_column(connection, "status", false);
    let forms = project.path_forms();
    let rows = connection
        .query(
            &format!(
                "SELECT pipeline_uuid, {status} FROM pipeline_schedule WHERE repo_path IN \
                 (?, ?) OR repo_path IS NULL"
            ),
            &[
                forms[0].clone(),
                forms.get(1).cloned().unwrap_or_else(|| forms[0].clone()),
            ],
        )
        .unwrap_or_default();
    let mut counts: HashMap<String, (i64, i64)> = HashMap::new();
    for row in rows {
        let pipeline = row.first().cloned().flatten().unwrap_or_default();
        let active = row
            .get(1)
            .cloned()
            .flatten()
            .is_some_and(|s| s.eq_ignore_ascii_case("active"));
        let entry = counts.entry(pipeline).or_default();
        entry.1 += 1;
        entry.0 += i64::from(active);
    }
    counts
}

pub fn list(args: &Args) -> Result<String, Outcome> {
    if args.positional_count() != 1 {
        return Err(Outcome::Python("the arguments".into()));
    }
    let project = crate::open_project(args.positional(0))?;
    let mut connection = db::connect(&project.database).ok();
    let counts = connection
        .as_mut()
        .map(|c| trigger_counts(c, &project))
        .unwrap_or_default();
    let mut rows = Vec::new();
    for uuid in uuids(&project.path) {
        let last = connection
            .as_mut()
            .and_then(|c| last_run_statuses(c, &project, &uuid));
        let (active, total) = counts.get(&uuid).copied().unwrap_or((0, 0));
        match read(&project.path, &uuid) {
            Ok(pipeline) => rows.push(Listed {
                pipeline: uuid,
                kind: pipeline.kind,
                blocks: pipeline.blocks.len(),
                triggers_active: active,
                triggers: total,
                last_run: last
                    .map(|(id, status, _)| serde_json::json!({"id": id, "status": status})),
                error: None,
            }),
            Err(error) => rows.push(Listed {
                pipeline: uuid,
                kind: String::new(),
                blocks: 0,
                triggers_active: active,
                triggers: total,
                last_run: None,
                error: Some(error),
            }),
        }
    }
    if args.flag("--json") {
        return Ok(
            serde_json::to_string_pretty(&serde_json::json!({"pipelines": rows}))
                .expect("pipelines serialize")
                + "\n",
        );
    }
    if rows.is_empty() {
        return Ok(
            "No pipelines in this project yet: make one in the editor, or with mage \
                   init and its example_pipeline.\n"
                .into(),
        );
    }
    let headers = ["PIPELINE", "TYPE", "BLOCKS", "TRIGGERS", "LAST RUN"];
    let lines: Vec<Vec<String>> = rows
        .iter()
        .map(|r| {
            vec![
                r.pipeline.clone(),
                if r.error.is_some() {
                    "?".into()
                } else {
                    r.kind.clone()
                },
                r.blocks.to_string(),
                if r.triggers == 0 {
                    "-".into()
                } else {
                    format!("{}/{} active", r.triggers_active, r.triggers)
                },
                match (&r.error, &r.last_run) {
                    (Some(error), _) => error.clone(),
                    (None, Some(run)) => format!(
                        "{} (run {})",
                        run["status"].as_str().unwrap_or_default(),
                        run["id"]
                    ),
                    (None, None) => "never ran".into(),
                },
            ]
        })
        .collect();
    let widths: Vec<usize> = headers
        .iter()
        .enumerate()
        .map(|(i, h)| {
            lines
                .iter()
                .map(|l| l[i].chars().count())
                .chain([h.len()])
                .max()
                .unwrap_or(0)
        })
        .collect();
    let out = crate::triggers::out_table(&headers, lines, &widths, &[4]);
    style::hint(&format!(
        "mage pipelines graph {project} <pipeline> draws one; mage health {project} \
         <pipeline> shows how it runs.",
        project = args.positional(0)
    ));
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(uuid: &str, upstream: &[&str]) -> Block {
        Block {
            uuid: uuid.into(),
            kind: "transformer".into(),
            language: "python".into(),
            upstream: upstream
                .iter()
                .map(std::string::ToString::to_string)
                .collect(),
            dynamic: false,
        }
    }

    fn pipeline(blocks: Vec<Block>) -> Pipeline {
        Pipeline {
            uuid: "p".into(),
            name: "p".into(),
            kind: "python".into(),
            description: None,
            blocks,
        }
    }

    #[test]
    fn settings_resolve_from_defaults_project_pipeline_and_block() {
        let dir = std::env::temp_dir().join(format!("mage-settings-{}", std::process::id()));
        let pipeline_dir = dir.join("pipelines").join("p");
        std::fs::create_dir_all(&pipeline_dir).unwrap();
        std::fs::write(
            dir.join("metadata.yaml"),
            "retry_config:\n  retries: 2\n  delay: 10\n",
        )
        .unwrap();
        std::fs::write(
            pipeline_dir.join("metadata.yaml"),
            "retry_config:\n  retries: 3\n  delay: ''\nconcurrency_config:\n  \
             block_run_limit: 5\nexecutor_type: k8s\nblocks:\n- uuid: load\n  \
             retry_config:\n    retries: 5\n  timeout: 600\n- uuid: plain\n",
        )
        .unwrap();

        let found = settings(&dir, "p");
        std::fs::remove_dir_all(&dir).unwrap();

        let setting = |value: serde_json::Value, from| Setting { value, from };
        assert_eq!(
            found.retry_config["retries"],
            setting(3.into(), Source::Pipeline)
        );
        // A blank value inherits the project's.
        assert_eq!(
            found.retry_config["delay"],
            setting(10.into(), Source::Project)
        );
        assert_eq!(
            found.retry_config["max_delay"],
            setting(60.into(), Source::Default)
        );
        assert_eq!(
            found.concurrency_config["block_run_limit"],
            setting(5.into(), Source::Pipeline)
        );
        assert_eq!(found.executor_type, setting("k8s".into(), Source::Pipeline));
        assert_eq!(
            found.blocks.keys().collect::<Vec<_>>(),
            ["load"],
            "only blocks with their own settings"
        );
        assert_eq!(found.blocks["load"].timeout, Some(600.into()));
        assert_eq!(
            found.blocks["load"].retry_config["retries"],
            setting(5.into(), Source::Block)
        );
    }

    #[test]
    fn layers_follow_the_longest_path() {
        let p = pipeline(vec![
            block("a", &[]),
            block("b", &["a"]),
            block("c", &["a", "b"]),
            block("d", &[]),
        ]);
        let depth = layers(&p);
        assert_eq!(
            (depth["a"], depth["b"], depth["c"], depth["d"]),
            (0, 1, 2, 0)
        );
    }

    #[test]
    fn cycles_and_unknown_blocks_are_problems() {
        let dir = std::env::temp_dir();
        let p = pipeline(vec![
            block("a", &["b"]),
            block("b", &["a"]),
            block("c", &["x"]),
        ]);
        let found = problems(&dir, &p);
        let text: Vec<&str> = found.iter().map(|(p, _)| p.as_str()).collect();
        assert!(text.iter().any(|t| t.contains("waits for x")), "{text:?}");
        assert!(text.iter().any(|t| t.contains("cycle")), "{text:?}");
        let drawn = graph_text(&p, None);
        assert!(drawn.contains("In a cycle, not drawn: a, b"), "{drawn}");
    }

    #[test]
    fn unknown_types_and_unmarked_functions_are_problems() {
        let root = std::env::temp_dir().join(format!("mage_validate_{}", std::process::id()));
        let dir = &root;
        std::fs::create_dir_all(dir.join("data_loaders")).unwrap();
        std::fs::write(
            dir.join("data_loaders/unmarked.py"),
            "def load(*args, **kwargs):\n    return 1\n",
        )
        .unwrap();
        std::fs::write(
            dir.join("data_loaders/marked.py"),
            "@data_loader\ndef load(*args, **kwargs):\n    return 1\n",
        )
        .unwrap();
        let mut odd = block("odd", &[]);
        odd.kind = "data_loaderz".into();
        let mut unmarked = block("unmarked", &[]);
        unmarked.kind = "data_loader".into();
        let mut marked = block("marked", &[]);
        marked.kind = "data_loader".into();
        let p = pipeline(vec![odd, unmarked, marked]);
        let found = problems(dir, &p);
        let _ = std::fs::remove_dir_all(dir);
        let text: Vec<&str> = found.iter().map(|(p, _)| p.as_str()).collect();
        assert!(
            text.iter().any(|t| t.contains("\"data_loaderz\"")),
            "{text:?}"
        );
        assert!(
            text.iter()
                .any(|t| t.contains("unmarked") && t.contains("@data_loader")),
            "{text:?}"
        );
        assert!(!text.iter().any(|t| t.starts_with("marked")), "{text:?}");
    }

    #[test]
    fn the_graph_names_each_block_with_what_it_waits_for() {
        let p = pipeline(vec![block("load", &[]), block("clean", &["load"])]);
        let drawn = graph_text(&p, None);
        assert!(drawn.contains("2 block"));
        assert!(drawn.contains("clean"));
        assert!(drawn.contains("← load"));
    }
}
