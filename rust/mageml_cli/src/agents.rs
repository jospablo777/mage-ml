//! `mage agents`: the guidance for coding agents that ships with `MageML`. The skills are in the
//! open Agent Skills format (a folder per skill with a `SKILL.md`), in the mage-ml package at
//! `mage_ai/agent_skills/skills`, so a project gets the ones of the `MageML` it runs. `install`
//! copies them to `.agents/skills/` (and to every other `--skills-dir`, for agent tools that
//! read their own folder) and writes a section of `AGENTS.md` (and of every other
//! `--instructions-file`) that says where they are; `check` says whether a project's copies
//! are those of the installed `MageML`; `pack` zips each skill for apps that take uploads.
//!
//! `.agents/mageml.json` records what was installed in each folder and each file's `SHA-256`,
//! so an update replaces only the files `MageML` wrote and leaves a skill the user edited as
//! it is. Skills named `mageml-dev-*` are for work on `MageML` itself and never installed.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use yaml_rust2::YamlLoader;

use crate::args::Args;
use crate::{Outcome, fail, python, style};

/// Where the skills go, from the root of the repository or project.
const SKILLS_DIR: &str = ".agents/skills";
/// The instructions file that gets `MageML`'s section, from the same root.
const INSTRUCTIONS_FILE: &str = "AGENTS.md";
/// Skills for changing `MageML` itself: in the repository, not in users' projects.
const DEV_PREFIX: &str = "mageml-dev-";
/// What `install` wrote, from the same root.
const MANIFEST: &str = ".agents/mageml.json";
/// The section of `AGENTS.md` `MageML` owns; the rest of the file is the user's.
const START: &str = "<!-- mageml-agents:start -->";
const END: &str = "<!-- mageml-agents:end -->";
/// For tests and checkouts: the folder that holds `skills/`, `project_agents.md` and
/// `areas.yaml`.
const BUNDLE_ENV: &str = "MAGE_AGENT_SKILLS";
/// The heading of the skills no area names, when other skills have areas.
const OTHER_AREA: &str = "Other";
/// The `MageML` version a bundle from `MAGE_AGENT_SKILLS` stands for.
const VERSION_ENV: &str = "MAGE_AGENT_SKILLS_VERSION";

/// The skills of the installed `MageML`.
#[derive(Debug)]
struct Bundle {
    version: String,
    template: String,
    skills: Vec<Skill>,
    /// The areas the skills are listed under, in order (`areas.yaml`); empty in a bundle
    /// without the file, which lists its skills in one table.
    areas: Vec<Area>,
}

/// A group of skills that serve one kind of work, such as "Design and build pipelines".
#[derive(Debug, PartialEq)]
struct Area {
    title: String,
    skills: Vec<String>,
}

#[derive(Debug)]
struct Skill {
    name: String,
    description: String,
    /// Paths from the skill's folder, with their bytes.
    files: BTreeMap<String, Vec<u8>>,
}

/// `<skill>/<path>` to the `SHA-256` of what was written in one skills folder.
type Digests = BTreeMap<String, String>;

#[derive(Debug, Default, Serialize, Deserialize)]
struct Manifest {
    mageml: String,
    /// Each skills folder, from the root, with what was written there.
    #[serde(default)]
    skills: BTreeMap<String, Digests>,
    /// The instructions files that hold `MageML`'s section, from the root.
    #[serde(default)]
    instructions: Vec<String>,
    /// Written by mage-cli 0.1.3, one folder: read, then kept as `skills`.
    #[serde(default, skip_serializing)]
    skills_dir: String,
    #[serde(default, skip_serializing)]
    files: Digests,
}

impl Manifest {
    /// The manifest in this version's form, whichever version wrote it.
    fn upgraded(mut self) -> Manifest {
        if self.skills.is_empty() && !self.skills_dir.is_empty() {
            let files = std::mem::take(&mut self.files);
            self.skills
                .insert(std::mem::take(&mut self.skills_dir), files);
        }
        if self.instructions.is_empty() && !self.skills.is_empty() {
            self.instructions.push(INSTRUCTIONS_FILE.into());
        }
        self
    }
}

/// What `install` or `check` found for a skill.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum State {
    /// As this `MageML` ships it.
    Current,
    /// Written by an older `MageML`, not edited since.
    Outdated,
    /// Changed after `MageML` wrote it, or there before `MageML`: left as it is.
    Edited,
    /// Not in the project.
    Missing,
    /// In the project from an older `MageML`, which no longer ships it.
    Retired,
}

impl State {
    fn word(self) -> &'static str {
        match self {
            State::Current => "current",
            State::Outdated => "outdated",
            State::Edited => "edited",
            State::Missing => "missing",
            State::Retired => "retired",
        }
    }
}

pub fn sha256(bytes: &[u8]) -> String {
    ring::digest::digest(&ring::digest::SHA256, bytes)
        .as_ref()
        .iter()
        .fold(String::with_capacity(64), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        })
}

/// The `name` and `description` of a `SKILL.md`'s front matter.
fn front_matter(text: &str) -> Option<(String, String)> {
    let rest = text.strip_prefix("---\n")?;
    let end = rest.find("\n---")?;
    let docs = YamlLoader::load_from_str(&rest[..end]).ok()?;
    let doc = docs.first()?;
    let field = |key: &str| doc[key].as_str().map(str::trim).map(str::to_string);
    Some((field("name")?, field("description")?))
}

/// The areas of an `areas.yaml`: a list of `title` and `skills`. An entry without a title
/// is left out; names are checked against the skills when they are grouped.
fn areas(text: &str) -> Vec<Area> {
    let Ok(docs) = YamlLoader::load_from_str(text) else {
        return Vec::new();
    };
    docs.first()
        .and_then(|doc| doc.as_vec())
        .map(|entries| {
            entries
                .iter()
                .filter_map(|entry| {
                    let skills = entry["skills"]
                        .as_vec()?
                        .iter()
                        .filter_map(|name| name.as_str().map(str::to_string))
                        .collect();
                    Some(Area {
                        title: entry["title"].as_str()?.trim().to_string(),
                        skills,
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Every file under `folder`, by its path from it, without caches and editor litter.
fn files_under(folder: &Path) -> std::io::Result<BTreeMap<String, Vec<u8>>> {
    fn walk(
        base: &Path,
        folder: &Path,
        found: &mut BTreeMap<String, Vec<u8>>,
    ) -> std::io::Result<()> {
        for entry in std::fs::read_dir(folder)? {
            let path = entry?.path();
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            let compiled = path
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("pyc"));
            if name == "__pycache__" || name == ".DS_Store" || compiled {
                continue;
            }
            if path.is_dir() {
                walk(base, &path, found)?;
            } else {
                let relative = path.strip_prefix(base).unwrap_or(&path);
                let key = relative
                    .components()
                    .map(|c| c.as_os_str().to_string_lossy().into_owned())
                    .collect::<Vec<_>>()
                    .join("/");
                found.insert(key, std::fs::read(&path)?);
            }
        }
        Ok(())
    }
    let mut found = BTreeMap::new();
    walk(folder, folder, &mut found)?;
    Ok(found)
}

impl Bundle {
    /// The bundle in `folder`: `skills/<name>/SKILL.md`, `project_agents.md` and, when it
    /// is there, `areas.yaml`.
    fn read(folder: &Path, version: String) -> Result<Bundle, String> {
        let template = std::fs::read_to_string(folder.join("project_agents.md"))
            .map_err(|e| format!("{}: {e}", folder.join("project_agents.md").display()))?;
        let areas = std::fs::read_to_string(folder.join("areas.yaml"))
            .map(|text| areas(&text))
            .unwrap_or_default();
        let skills_folder = folder.join("skills");
        let mut names: Vec<PathBuf> = std::fs::read_dir(&skills_folder)
            .map_err(|e| format!("{}: {e}", skills_folder.display()))?
            .filter_map(|entry| entry.ok().map(|e| e.path()))
            .filter(|path| path.join("SKILL.md").is_file())
            .filter(|path| {
                !path
                    .file_name()
                    .is_some_and(|n| n.to_string_lossy().starts_with(DEV_PREFIX))
            })
            .collect();
        names.sort();
        let mut skills = Vec::with_capacity(names.len());
        for folder in names {
            let dir_name = folder
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            let text = std::fs::read_to_string(folder.join("SKILL.md"))
                .map_err(|e| format!("{}: {e}", folder.display()))?;
            let (name, description) = front_matter(&text).ok_or_else(|| {
                format!("{}/SKILL.md has no name and description", folder.display())
            })?;
            if name != dir_name {
                return Err(format!("{} names itself {name}", folder.display()));
            }
            let files = files_under(&folder).map_err(|e| format!("{}: {e}", folder.display()))?;
            skills.push(Skill {
                name,
                description,
                files,
            });
        }
        Ok(Bundle {
            version,
            template,
            skills,
            areas,
        })
    }

    /// The bundle of the installed `MageML`, as its Python finds the package.
    fn installed() -> Result<Bundle, Outcome> {
        if let Some(folder) = std::env::var_os(BUNDLE_ENV).filter(|v| !v.is_empty()) {
            let version = std::env::var(VERSION_ENV).unwrap_or_else(|_| "dev".into());
            return Bundle::read(Path::new(&folder), version).map_err(|e| fail(1, &e));
        }
        // find_spec does not import mage_ai: about 20 ms.
        let script = "import importlib.util as u, importlib.metadata as m\n\
                      print(u.find_spec('mage_ai').submodule_search_locations[0])\n\
                      try:\n    print(m.version('mage-ml'))\n\
                      except m.PackageNotFoundError:\n    print('dev')\n";
        let interpreter = python::interpreter();
        let output = std::process::Command::new(&interpreter)
            .args(["-I", "-c", script])
            .output()
            .map_err(|e| {
                fail(
                    1,
                    &format!(
                        "Could not start Python ({}) to find MageML's skills: {e}. Set {} to \
                         the interpreter MageML is installed in.",
                        interpreter.display(),
                        python::PYTHON_ENV
                    ),
                )
            })?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let mut lines = stdout.lines();
        let (Some(package), Some(version), true) =
            (lines.next(), lines.next(), output.status.success())
        else {
            return Err(fail(
                1,
                &format!(
                    "MageML is not installed for {}: {}",
                    interpreter.display(),
                    String::from_utf8_lossy(&output.stderr).trim()
                ),
            ));
        };
        Bundle::read(
            &Path::new(package).join("agent_skills"),
            version.to_string(),
        )
        .map_err(|e| fail(1, &e))
    }

    /// The `AGENTS.md` section for a project at `project` (from the root), skills in
    /// `skills_dirs` (the first is named; the others hold the same files).
    fn section(&self, project: &str, skills_dirs: &[String]) -> String {
        let skills_dir = skills_dirs.first().map_or(SKILLS_DIR, String::as_str);
        let table = |skills: &[&Skill]| {
            skills.iter().fold(
                String::from("| Skill | What it does |\n| --- | --- |\n"),
                |mut rows, skill| {
                    let _ = writeln!(
                        rows,
                        "| `{}` | {} |",
                        skill.name,
                        first_sentence(&skill.description)
                    );
                    rows
                },
            )
        };
        let groups = self.grouped();
        let listed = match groups.as_slice() {
            // A bundle without areas: one table, as before.
            [(None, skills)] => table(skills),
            groups => groups
                .iter()
                .fold(String::new(), |mut text, (title, skills)| {
                    let _ = writeln!(
                        text,
                        "#### {}\n\n{}",
                        title.unwrap_or(OTHER_AREA),
                        table(skills)
                    );
                    text
                }),
        };
        let body = self
            .template
            .replace("{{version}}", &self.version)
            .replace("{{project}}", project)
            .replace("{{skills_dir}}", skills_dir)
            .replace("{{skills}}", listed.trim_end());
        format!("{START}\n{}\n{END}\n", body.trim())
    }

    /// The skills under their areas, in the areas' order and each area's own. A skill no
    /// area names comes last, under no title, so a skill is never left out of a list; a
    /// name that is no skill is passed over.
    fn grouped(&self) -> Vec<(Option<&str>, Vec<&Skill>)> {
        let mut groups: Vec<(Option<&str>, Vec<&Skill>)> = self
            .areas
            .iter()
            .map(|area| {
                let skills = area
                    .skills
                    .iter()
                    .filter_map(|name| self.skills.iter().find(|skill| &skill.name == name))
                    .collect();
                (Some(area.title.as_str()), skills)
            })
            .filter(|(_, skills): &(_, Vec<&Skill>)| !skills.is_empty())
            .collect();
        let rest: Vec<&Skill> = self
            .skills
            .iter()
            .filter(|skill| {
                !self
                    .areas
                    .iter()
                    .any(|area| area.skills.contains(&skill.name))
            })
            .collect();
        if !rest.is_empty() {
            groups.push((None, rest));
        }
        groups
    }
}

/// `n` and the noun, singular for one.
fn count(n: usize, noun: &str) -> String {
    if n == 1 {
        format!("1 {noun}")
    } else {
        format!("{n} {noun}s")
    }
}

/// A description's first sentence: what the skill does, for `AGENTS.md`'s table.
fn first_sentence(text: &str) -> &str {
    text.find(". ").map_or(text, |end| &text[..=end])
}

/// The folder that holds `.git`, from `start` up; None outside a repository.
fn git_root(start: &Path) -> Option<PathBuf> {
    start
        .ancestors()
        .find(|folder| folder.join(".git").exists())
        .map(Path::to_path_buf)
}

/// A path from `root` with `/`, or `.` for the root itself.
fn relative(path: &Path, root: &Path) -> String {
    match path.strip_prefix(root) {
        Ok(rest) if rest.as_os_str().is_empty() => ".".into(),
        Ok(rest) => rest.to_string_lossy().replace('\\', "/"),
        Err(_) => path.to_string_lossy().into_owned(),
    }
}

/// The project, the root that gets `AGENTS.md`, and the skills folders and instructions
/// files from the root.
struct Place {
    project: PathBuf,
    root: PathBuf,
    skills_dirs: Vec<String>,
    instructions: Vec<String>,
}

/// A path inside the root, given on the command line: relative, without `..`, without a
/// trailing `/`, each given once.
fn inside_root(given: Vec<String>, default: &str, option: &str) -> Result<Vec<String>, Outcome> {
    let mut paths: Vec<String> = Vec::new();
    for path in given {
        let path = path.replace('\\', "/").trim_end_matches('/').to_string();
        if path.is_empty()
            || Path::new(&path).is_absolute()
            || path.split('/').any(|part| part == "..")
        {
            return Err(fail(
                2,
                &format!("{option} is a path inside the root, such as {default}: not {path:?}."),
            ));
        }
        if !paths.contains(&path) {
            paths.push(path);
        }
    }
    if paths.is_empty() {
        paths.push(default.into());
    }
    Ok(paths)
}

fn place(args: &Args, command: &str) -> Result<Place, Outcome> {
    let given = if args.positional_count() == 0 {
        "."
    } else {
        args.positional(0)
    };
    let project = std::fs::canonicalize(given)
        .ok()
        .filter(|p| p.is_dir())
        .ok_or_else(|| fail(4, &format!("No folder at {given}.")))?;
    let root = match args.value("--root") {
        Some(root) => std::fs::canonicalize(&root)
            .ok()
            .filter(|p| p.is_dir())
            .ok_or_else(|| fail(4, &format!("No folder at {root} (--root).")))?,
        None => git_root(&project).unwrap_or_else(|| project.clone()),
    };
    if !project.starts_with(&root) {
        return Err(fail(
            2,
            &format!(
                "{} is not inside {} (--root): the agent that opens the root would not find \
                 the project. See `mage help {command}`.",
                project.display(),
                root.display()
            ),
        ));
    }
    Ok(Place {
        project,
        root,
        skills_dirs: inside_root(args.values("--skills-dir"), SKILLS_DIR, "--skills-dir")?,
        instructions: inside_root(
            args.values("--instructions-file"),
            INSTRUCTIONS_FILE,
            "--instructions-file",
        )?,
    })
}

fn read_manifest(root: &Path) -> Option<Manifest> {
    let text = std::fs::read_to_string(root.join(MANIFEST)).ok()?;
    serde_json::from_str::<Manifest>(&text)
        .ok()
        .map(Manifest::upgraded)
}

/// A skill's state in a folder, against the shipped one and what was recorded there.
fn skill_state(skill: &Skill, folder: &Path, recorded: &Digests) -> State {
    let mut any_present = false;
    let mut outdated = false;
    for (path, shipped) in &skill.files {
        let Ok(present) = std::fs::read(folder.join(path)) else {
            outdated = true;
            continue;
        };
        any_present = true;
        let digest = sha256(&present);
        if recorded.get(&format!("{}/{path}", skill.name)) != Some(&digest) {
            // Not what MageML wrote: the user's (or there before the first install).
            return State::Edited;
        }
        if digest != sha256(shipped) {
            outdated = true;
        }
    }
    // A file the manifest recorded for this skill that is gone from the bundle.
    let prefix = format!("{}/", skill.name);
    if recorded
        .keys()
        .filter_map(|key| key.strip_prefix(&prefix))
        .any(|path| !skill.files.contains_key(path))
    {
        outdated = true;
    }
    if !any_present {
        State::Missing
    } else if outdated {
        State::Outdated
    } else {
        State::Current
    }
}

/// Recorded skills the bundle no longer has.
fn retired<'a>(recorded: &'a Digests, bundle: &Bundle) -> Vec<&'a str> {
    let mut names: Vec<&str> = recorded
        .keys()
        .filter_map(|key| key.split('/').next())
        .filter(|name| bundle.skills.iter().all(|s| s.name != *name))
        .collect();
    names.dedup();
    names
}

/// An instructions file without `MageML`'s section (for a file dropped from the list).
fn without_section(text: &str) -> String {
    match (text.find(START), text.find(END)) {
        (Some(start), Some(end)) if start < end => {
            let after = &text[end + END.len()..];
            let after = after.strip_prefix('\n').unwrap_or(after);
            let before = text[..start].trim_end_matches('\n');
            if before.is_empty() {
                after.trim_start_matches('\n').to_string()
            } else if after.is_empty() {
                format!("{before}\n")
            } else {
                format!("{before}\n\n{}", after.trim_start_matches('\n'))
            }
        }
        _ => text.to_string(),
    }
}

/// `AGENTS.md` with `MageML`'s section put in place of the old one, or added at the end.
fn with_section(existing: Option<&str>, section: &str) -> String {
    let Some(text) = existing else {
        return section.to_string();
    };
    if let (Some(start), Some(end)) = (text.find(START), text.find(END))
        && start < end
    {
        let after = &text[end + END.len()..];
        let after = after.strip_prefix('\n').unwrap_or(after);
        return format!("{}{section}{after}", &text[..start]);
    }
    let separator = if text.is_empty() || text.ends_with("\n\n") {
        ""
    } else if text.ends_with('\n') {
        "\n"
    } else {
        "\n\n"
    };
    format!("{text}{separator}{section}")
}

pub fn list(args: &Args) -> Result<String, Outcome> {
    let bundle = Bundle::installed()?;
    if args.flag("--json") {
        let skills: Vec<_> = bundle
            .grouped()
            .iter()
            .flat_map(|(title, skills)| {
                skills.iter().map(move |s| {
                    serde_json::json!({
                        "name": s.name, "description": s.description, "area": title,
                    })
                })
            })
            .collect();
        let value = serde_json::json!({"mageml": bundle.version, "skills": skills});
        return Ok(serde_json::to_string_pretty(&value).expect("skills serialize") + "\n");
    }
    let width = bundle
        .skills
        .iter()
        .map(|s| s.name.len())
        .max()
        .unwrap_or(0);
    let mut out = format!(
        "{} for coding agents in MageML {}\n",
        count(bundle.skills.len(), "skill"),
        bundle.version
    );
    for (title, skills) in bundle.grouped() {
        if let Some(title) = title {
            let _ = writeln!(out, "\n{}", style::bold(title));
        } else if !bundle.areas.is_empty() {
            let _ = writeln!(out, "\n{}", style::bold(OTHER_AREA));
        }
        for skill in skills {
            let _ = writeln!(
                out,
                "  {}  {}",
                style::bold(&format!("{:<width$}", skill.name)),
                first_sentence(&skill.description)
            );
        }
    }
    out.push_str(&style::dim(
        "mage agents install puts them in a project, with a section of AGENTS.md.\n",
    ));
    Ok(out)
}

/// An install in one skills folder: what was recorded there, what is written now, the
/// tallies and the skills left as edited.
struct Installer<'a> {
    old: &'a Digests,
    skills_root: PathBuf,
    force: bool,
    files: Digests,
    counts: BTreeMap<&'static str, usize>,
    kept: Vec<String>,
}

fn write_error(path: &Path, error: &std::io::Error) -> Outcome {
    fail(1, &format!("{}: {error}", path.display()))
}

/// Writes `bytes` to `target`, making its folders.
fn write_file(target: &Path, bytes: &[u8]) -> Result<(), Outcome> {
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent).map_err(|e| write_error(parent, &e))?;
    }
    std::fs::write(target, bytes).map_err(|e| write_error(target, &e))
}

impl Installer<'_> {
    /// Keeps the old manifest's record of a skill left as the user edited it.
    fn keep(&mut self, name: &str) {
        let prefix = format!("{name}/");
        self.files.extend(
            self.old
                .iter()
                .filter(|(key, _)| key.starts_with(&prefix))
                .map(|(key, digest)| (key.clone(), digest.clone())),
        );
        self.kept.push(name.to_string());
    }

    fn skill(&mut self, skill: &Skill) -> Result<(), Outcome> {
        let folder = self.skills_root.join(&skill.name);
        let state = skill_state(skill, &folder, self.old);
        if state == State::Edited && !self.force {
            self.keep(&skill.name);
            return Ok(());
        }
        if state != State::Current {
            // Files an older MageML wrote that this one no longer has.
            let prefix = format!("{}/", skill.name);
            for path in self.old.keys().filter_map(|k| k.strip_prefix(&prefix)) {
                if !skill.files.contains_key(path) {
                    let _ = std::fs::remove_file(folder.join(path));
                }
            }
            for (path, bytes) in &skill.files {
                write_file(&folder.join(path), bytes)?;
            }
        }
        let tally = match state {
            State::Current => "unchanged",
            State::Missing => "added",
            _ => "updated",
        };
        *self.counts.entry(tally).or_default() += 1;
        for (path, bytes) in &skill.files {
            self.files
                .insert(format!("{}/{path}", skill.name), sha256(bytes));
        }
        Ok(())
    }

    /// A skill an older `MageML` installed and this one does not ship: removed unless edited.
    fn retire(&mut self, name: &str) {
        let prefix = format!("{name}/");
        let edited = self
            .old
            .iter()
            .filter(|(key, _)| key.starts_with(&prefix))
            .any(|(key, digest)| {
                std::fs::read(self.skills_root.join(key))
                    .is_ok_and(|bytes| sha256(&bytes) != *digest)
            });
        if edited && !self.force {
            self.keep(name);
            return;
        }
        let _ = std::fs::remove_dir_all(self.skills_root.join(name));
        *self.counts.entry("removed").or_default() += 1;
    }

    fn summary(&self) -> String {
        let parts: Vec<String> = ["added", "updated", "unchanged", "removed"]
            .iter()
            .filter_map(|word| self.counts.get(word).map(|n| format!("{n} {word}")))
            .collect();
        if parts.is_empty() {
            "nothing written".into()
        } else {
            parts.join(", ")
        }
    }
}

/// Writes `MageML`'s section of an instructions file: created, updated or unchanged.
fn write_agents_md(path: &Path, section: &str) -> Result<&'static str, Outcome> {
    let existing = std::fs::read_to_string(path).ok();
    let updated = with_section(existing.as_deref(), section);
    let state = match &existing {
        Some(text) if *text == updated => return Ok("unchanged"),
        Some(_) => "updated",
        None => "created",
    };
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| write_error(parent, &e))?;
    }
    std::fs::write(path, &updated).map_err(|e| write_error(path, &e))?;
    Ok(state)
}

/// Removes what `MageML` wrote in a skills folder dropped from the list, keeping files the
/// user edited; returns the skills left there because of them.
fn clean_folder(skills_root: &Path, recorded: &Digests, force: bool) -> Vec<String> {
    let mut kept: Vec<String> = Vec::new();
    for (key, digest) in recorded {
        let path = skills_root.join(key);
        let edited = std::fs::read(&path).is_ok_and(|bytes| sha256(&bytes) != *digest);
        if edited && !force {
            let name = key.split('/').next().unwrap_or_default().to_string();
            if !kept.contains(&name) {
                kept.push(name);
            }
        } else {
            let _ = std::fs::remove_file(&path);
        }
    }
    // Folders emptied by the removals, deepest first; the user's files keep theirs.
    let mut folders: Vec<PathBuf> = recorded
        .keys()
        .flat_map(|key| {
            Path::new(key)
                .ancestors()
                .skip(1)
                .filter(|p| !p.as_os_str().is_empty())
                .map(|p| skills_root.join(p))
                .collect::<Vec<_>>()
        })
        .collect();
    folders.sort_by_key(|p| std::cmp::Reverse(p.components().count()));
    folders.dedup();
    for folder in folders
        .iter()
        .chain(std::iter::once(&skills_root.to_path_buf()))
    {
        let _ = std::fs::remove_dir(folder);
    }
    kept
}

/// Skills of this bundle found in a `skills` folder one or two levels under the root that
/// the manifest does not record: copies an older install or a person left, which an agent
/// reading that folder would use instead of the current ones.
fn strays(root: &Path, recorded: &[String], bundle: &Bundle) -> Vec<String> {
    let mut found = Vec::new();
    let Ok(entries) = std::fs::read_dir(root) else {
        return found;
    };
    let mut candidates: Vec<String> = Vec::new();
    for entry in entries.filter_map(std::result::Result::ok) {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name == "node_modules" || name == ".git" || !entry.path().is_dir() {
            continue;
        }
        if name == "skills" {
            candidates.push(name.clone());
        }
        if entry.path().join("skills").is_dir() {
            candidates.push(format!("{name}/skills"));
        }
    }
    candidates.sort();
    for folder in candidates.iter().filter(|c| !recorded.contains(c)) {
        let names: Vec<&str> = bundle
            .skills
            .iter()
            .map(|s| s.name.as_str())
            .filter(|n| root.join(folder).join(n).join("SKILL.md").is_file())
            .collect();
        if !names.is_empty() {
            found.push(format!("{folder} ({})", count(names.len(), "skill")));
        }
    }
    found
}

/// Writes the section to each instructions file of `place` and takes it out of the files an
/// earlier install wrote and this one does not name; one line about each.
fn write_instructions(
    place: &Place,
    old: &[String],
    section: &str,
    here: &Path,
) -> Result<String, Outcome> {
    let mut out = String::new();
    for file in &place.instructions {
        let path = place.root.join(file);
        let state = write_agents_md(&path, section)?;
        let _ = writeln!(out, "  {file} {state}: {}", relative(&path, here));
    }
    for file in old.iter().filter(|f| !place.instructions.contains(f)) {
        let path = place.root.join(file);
        if let Ok(text) = std::fs::read_to_string(&path) {
            let cleaned = without_section(&text);
            if cleaned != text {
                std::fs::write(&path, cleaned).map_err(|e| write_error(&path, &e))?;
                let _ = writeln!(out, "  {file}: MageML's section removed");
            }
        }
    }
    Ok(out)
}

pub fn install(args: &Args) -> Result<String, Outcome> {
    let place = place(args, "agents install")?;
    let bundle = Bundle::installed()?;
    let old = read_manifest(&place.root).unwrap_or_default();
    let force = args.flag("--force");
    let empty = Digests::new();
    let mut manifest = Manifest {
        mageml: bundle.version.clone(),
        instructions: place.instructions.clone(),
        ..Manifest::default()
    };
    let here = std::env::current_dir().unwrap_or_default();
    let mut out = String::new();
    let mut kept: Vec<String> = Vec::new();
    for skills_dir in &place.skills_dirs {
        let recorded = old.skills.get(skills_dir).unwrap_or(&empty);
        let mut installer = Installer {
            old: recorded,
            skills_root: place.root.join(skills_dir),
            force,
            files: Digests::new(),
            counts: BTreeMap::new(),
            kept: Vec::new(),
        };
        for skill in &bundle.skills {
            installer.skill(skill)?;
        }
        for name in retired(recorded, &bundle) {
            installer.retire(name);
        }
        let _ = writeln!(
            out,
            "{} MageML {} skills in {}: {}",
            style::status_as("✔", "completed"),
            bundle.version,
            relative(&installer.skills_root, &here),
            installer.summary()
        );
        kept.extend(
            installer
                .kept
                .iter()
                .map(|name| format!("{skills_dir}/{name}")),
        );
        manifest.skills.insert(skills_dir.clone(), installer.files);
    }
    for (skills_dir, recorded) in &old.skills {
        if place.skills_dirs.contains(skills_dir) {
            continue;
        }
        let left = clean_folder(&place.root.join(skills_dir), recorded, force);
        let _ = writeln!(
            out,
            "  {skills_dir} is no longer installed: MageML's files removed{}",
            if left.is_empty() {
                String::new()
            } else {
                format!(
                    "; {} you edited left there ({})",
                    count(left.len(), "skill"),
                    left.join(", ")
                )
            }
        );
    }
    let json = serde_json::to_string_pretty(&manifest).expect("manifest serializes") + "\n";
    write_file(&place.root.join(MANIFEST), json.as_bytes())?;
    let section = bundle.section(&relative(&place.project, &place.root), &place.skills_dirs);
    out.push_str(&write_instructions(
        &place,
        &old.instructions,
        &section,
        &here,
    )?);
    if !kept.is_empty() {
        let _ = writeln!(
            out,
            "  {} kept as you edited them: {} (--force replaces them)",
            kept.len(),
            kept.join(", ")
        );
    }
    let stray = strays(&place.root, &place.skills_dirs, &bundle);
    if !stray.is_empty() {
        let _ = writeln!(
            out,
            "  Also found, not installed by this command: {}. Delete them, or name them with \
             --skills-dir so they stay current.",
            stray.join(", ")
        );
    }
    Ok(out)
}

/// What `check` found: each folder's skills, each instructions file, stray copies.
struct Checked {
    by_folder: BTreeMap<String, Vec<(String, State)>>,
    instructions: BTreeMap<String, bool>,
    strays: Vec<String>,
}

impl Checked {
    fn new(place: &Place, bundle: &Bundle, manifest: &Manifest) -> Checked {
        let folders: Vec<String> = manifest.skills.keys().cloned().collect();
        let by_folder = manifest
            .skills
            .iter()
            .map(|(skills_dir, recorded)| {
                let skills_root = place.root.join(skills_dir);
                let mut states: Vec<(String, State)> = bundle
                    .skills
                    .iter()
                    .map(|skill| {
                        (
                            skill.name.clone(),
                            skill_state(skill, &skills_root.join(&skill.name), recorded),
                        )
                    })
                    .collect();
                states.extend(
                    retired(recorded, bundle)
                        .into_iter()
                        .map(|name| (name.to_string(), State::Retired)),
                );
                (skills_dir.clone(), states)
            })
            .collect();
        let section = bundle.section(&relative(&place.project, &place.root), &folders);
        let instructions = manifest
            .instructions
            .iter()
            .map(|file| {
                let current = std::fs::read_to_string(place.root.join(file))
                    .is_ok_and(|text| text.contains(&section));
                (file.clone(), current)
            })
            .collect();
        Checked {
            by_folder,
            instructions,
            strays: strays(&place.root, &folders, bundle),
        }
    }

    fn instructions_current(&self) -> bool {
        self.instructions.values().all(|c| *c)
    }

    fn all_current(&self) -> bool {
        self.instructions_current()
            && self.strays.is_empty()
            && self
                .by_folder
                .values()
                .flatten()
                .all(|(_, s)| *s == State::Current)
    }

    fn json(&self, bundle: &Bundle, manifest: &Manifest) -> String {
        // `skills`: each skill's worst state over the folders, as when there was one.
        let mut skills: BTreeMap<String, State> = BTreeMap::new();
        for (name, state) in self.by_folder.values().flatten() {
            let entry = skills.entry(name.clone()).or_insert(*state);
            if *entry == State::Current {
                *entry = *state;
            }
        }
        let word = |current: bool| if current { "current" } else { "outdated" };
        let folders: BTreeMap<_, BTreeMap<_, _>> = self
            .by_folder
            .iter()
            .map(|(f, states)| (f.clone(), states.iter().cloned().collect()))
            .collect();
        let instructions: BTreeMap<_, _> = self
            .instructions
            .iter()
            .map(|(f, c)| (f.clone(), word(*c)))
            .collect();
        let value = serde_json::json!({
            "mageml": bundle.version,
            "installed_by": manifest.mageml,
            "current": self.all_current(),
            "agents_md": word(self.instructions_current()),
            "instructions": instructions,
            "skills": skills,
            "folders": folders,
            "strays": self.strays,
        });
        serde_json::to_string_pretty(&value).expect("check serializes") + "\n"
    }

    fn text(&self, bundle: &Bundle, manifest: &Manifest) -> String {
        let mut out = String::new();
        if self.all_current() {
            let folders: Vec<&str> = self.by_folder.keys().map(String::as_str).collect();
            let _ = writeln!(
                out,
                "{} The project's {} in {} and {} are MageML {}'s.",
                style::status_as("✔", "completed"),
                count(bundle.skills.len(), "skill"),
                folders.join(", "),
                manifest.instructions.join(", "),
                bundle.version
            );
            return out;
        }
        let installed_by = if manifest.mageml == bundle.version {
            String::new()
        } else {
            format!(" (installed by MageML {})", manifest.mageml)
        };
        let _ = writeln!(
            out,
            "{} Not all of the project's skills are MageML {}'s{installed_by}:",
            style::status_as("✖", "failed"),
            bundle.version
        );
        let several = self.by_folder.len() > 1;
        for (folder, states) in &self.by_folder {
            for (name, state) in states.iter().filter(|(_, s)| *s != State::Current) {
                let shown = if several {
                    format!("{folder}/{name}")
                } else {
                    name.clone()
                };
                let _ = writeln!(out, "  {:<10} {shown}", state.word());
            }
        }
        for (file, _) in self.instructions.iter().filter(|(_, c)| !**c) {
            let _ = writeln!(out, "  {:<10} {file} section", "outdated");
        }
        for folder in &self.strays {
            let _ = writeln!(out, "  {:<10} {folder}", "stray");
        }
        out.push_str(&style::dim(
            "mage agents install updates them; edited skills stay unless --force; stray \
             copies are deleted by hand or named with --skills-dir.\n",
        ));
        out
    }
}

pub fn check(args: &Args) -> Result<String, Outcome> {
    let place = place(args, "agents check")?;
    let bundle = Bundle::installed()?;
    let Some(manifest) = read_manifest(&place.root) else {
        return Err(fail(
            1,
            &format!(
                "No MageML skills in {}: run mage agents install.",
                place.root.display()
            ),
        ));
    };
    let checked = Checked::new(&place, &bundle, &manifest);
    let out = if args.flag("--json") {
        checked.json(&bundle, &manifest)
    } else {
        checked.text(&bundle, &manifest)
    };
    crate::print(&out);
    Err(Outcome::Exit(i32::from(!checked.all_current())))
}

/// CRC-32 (IEEE), as zip files record it.
fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for byte in bytes {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0xEDB8_8320
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

/// A zip archive of `files` (path, bytes), stored without compression: skills are small
/// text, and every unzip tool reads stored entries.
fn zip_stored(files: &[(String, &[u8])]) -> Result<Vec<u8>, String> {
    let too_large = |what: &str| format!("{what} is too large for a zip without zip64");
    let mut archive: Vec<u8> = Vec::new();
    let mut central: Vec<u8> = Vec::new();
    for (name, bytes) in files {
        let offset = u32::try_from(archive.len()).map_err(|_| too_large("the archive"))?;
        let size = u32::try_from(bytes.len()).map_err(|_| too_large(name))?;
        let name_len = u16::try_from(name.len()).map_err(|_| too_large(name))?;
        let crc = crc32(bytes);
        // Version 2.0, flag bit 11 (UTF-8 names), method 0 (stored), time and date 0.
        let header = |signature: u32| {
            let mut h = signature.to_le_bytes().to_vec();
            if signature == 0x0201_4b50 {
                h.extend_from_slice(&20u16.to_le_bytes());
            }
            h.extend_from_slice(&20u16.to_le_bytes());
            h.extend_from_slice(&0x0800u16.to_le_bytes());
            h.extend_from_slice(&0u16.to_le_bytes());
            h.extend_from_slice(&0u32.to_le_bytes());
            h.extend_from_slice(&crc.to_le_bytes());
            h.extend_from_slice(&size.to_le_bytes());
            h.extend_from_slice(&size.to_le_bytes());
            h.extend_from_slice(&name_len.to_le_bytes());
            h.extend_from_slice(&0u16.to_le_bytes());
            h
        };
        archive.extend(header(0x0403_4b50));
        archive.extend_from_slice(name.as_bytes());
        archive.extend_from_slice(bytes);
        central.extend(header(0x0201_4b50));
        // Comment length, disk number, internal and external attributes, offset.
        central.extend_from_slice(&0u16.to_le_bytes());
        central.extend_from_slice(&0u16.to_le_bytes());
        central.extend_from_slice(&0u16.to_le_bytes());
        central.extend_from_slice(&0u32.to_le_bytes());
        central.extend_from_slice(&offset.to_le_bytes());
        central.extend_from_slice(name.as_bytes());
    }
    let entries = u16::try_from(files.len()).map_err(|_| too_large("the file count"))?;
    let central_offset = u32::try_from(archive.len()).map_err(|_| too_large("the archive"))?;
    let central_size = u32::try_from(central.len()).map_err(|_| too_large("the index"))?;
    archive.extend(central);
    archive.extend_from_slice(&0x0605_4b50u32.to_le_bytes());
    archive.extend_from_slice(&0u16.to_le_bytes());
    archive.extend_from_slice(&0u16.to_le_bytes());
    archive.extend_from_slice(&entries.to_le_bytes());
    archive.extend_from_slice(&entries.to_le_bytes());
    archive.extend_from_slice(&central_size.to_le_bytes());
    archive.extend_from_slice(&central_offset.to_le_bytes());
    archive.extend_from_slice(&0u16.to_le_bytes());
    Ok(archive)
}

/// One zip per skill, `<skill>/SKILL.md` and its files inside, for apps that take skills
/// as uploads instead of reading a project's folder.
pub fn pack(args: &Args) -> Result<String, Outcome> {
    let bundle = Bundle::installed()?;
    let out_dir = PathBuf::from(
        args.value("--out")
            .unwrap_or_else(|| "mageml-skills".into()),
    );
    std::fs::create_dir_all(&out_dir).map_err(|e| write_error(&out_dir, &e))?;
    for skill in &bundle.skills {
        let files: Vec<(String, &[u8])> = skill
            .files
            .iter()
            .map(|(path, bytes)| (format!("{}/{path}", skill.name), bytes.as_slice()))
            .collect();
        let archive = zip_stored(&files).map_err(|e| fail(1, &e))?;
        write_file(&out_dir.join(format!("{}.zip", skill.name)), &archive)?;
    }
    Ok(format!(
        "{} {} of MageML {} zipped in {}\n",
        style::status_as("✔", "completed"),
        count(bundle.skills.len(), "skill"),
        bundle.version,
        out_dir.display()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bundle(folder: &Path, skills: &[(&str, &str)]) {
        std::fs::create_dir_all(folder.join("skills")).unwrap();
        std::fs::write(
            folder.join("project_agents.md"),
            "## MageML {{version}}\nProject: {{project}}. Skills: {{skills_dir}}\n{{skills}}\n",
        )
        .unwrap();
        for (name, body) in skills {
            let dir = folder.join("skills").join(name);
            std::fs::create_dir_all(dir.join("references")).unwrap();
            std::fs::write(
                dir.join("SKILL.md"),
                format!(
                    "---\nname: {name}\ndescription: Does {name}. Use when needed.\n---\n{body}\n"
                ),
            )
            .unwrap();
            std::fs::write(dir.join("references/notes.md"), body).unwrap();
        }
    }

    fn temp(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("mage-agents-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn front_matter_gives_name_and_description() {
        let text =
            "---\nname: mageml-x\ndescription: Builds x. Use when y.\nlicense: MIT\n---\nbody";
        assert_eq!(
            front_matter(text),
            Some(("mageml-x".into(), "Builds x. Use when y.".into()))
        );
        assert_eq!(front_matter("no front matter"), None);
    }

    #[test]
    fn a_bundle_refuses_a_skill_named_after_another_folder() {
        let dir = temp("misnamed");
        bundle(&dir, &[("one", "a")]);
        std::fs::rename(dir.join("skills/one"), dir.join("skills/two")).unwrap();
        let error = Bundle::read(&dir, "1".into()).unwrap_err();
        assert!(error.contains("names itself one"), "{error}");
    }

    #[test]
    fn the_section_replaces_the_old_one_and_keeps_the_users_text() {
        let section = format!("{START}\nnew\n{END}\n");
        assert_eq!(with_section(None, &section), section);
        assert_eq!(
            with_section(Some("# Mine\n"), &section),
            format!("# Mine\n\n{section}")
        );
        let before = format!("# Mine\n\n{START}\nold\n{END}\n\n## Also mine\n");
        assert_eq!(
            with_section(Some(&before), &section),
            format!("# Mine\n\n{section}\n## Also mine\n")
        );
    }

    #[test]
    fn states_follow_what_was_written_and_what_ships() {
        let dir = temp("states");
        let shipped = temp("states-bundle");
        bundle(&shipped, &[("one", "v1")]);
        let b = Bundle::read(&shipped, "1".into()).unwrap();
        let skill = &b.skills[0];
        let folder = dir.join("one");
        let empty = Digests::new();
        assert_eq!(skill_state(skill, &folder, &empty), State::Missing);

        // Written by MageML, as shipped.
        std::fs::create_dir_all(folder.join("references")).unwrap();
        let mut manifest = Digests::new();
        for (path, bytes) in &skill.files {
            std::fs::write(folder.join(path), bytes).unwrap();
            manifest.insert(format!("one/{path}"), sha256(bytes));
        }
        assert_eq!(skill_state(skill, &folder, &manifest), State::Current);

        // A newer MageML ships other text: outdated, not edited.
        bundle(&shipped, &[("one", "v2")]);
        let newer = Bundle::read(&shipped, "2".into()).unwrap();
        assert_eq!(
            skill_state(&newer.skills[0], &folder, &manifest),
            State::Outdated
        );

        // The user changed a file: edited, whatever ships.
        std::fs::write(folder.join("references/notes.md"), "mine").unwrap();
        assert_eq!(
            skill_state(&newer.skills[0], &folder, &manifest),
            State::Edited
        );
        // A folder there before any install is the user's too.
        assert_eq!(skill_state(skill, &folder, &empty), State::Edited);
    }

    #[test]
    fn the_section_lists_each_skill_with_its_first_sentence() {
        let shipped = temp("section");
        bundle(&shipped, &[("alpha", "x"), ("beta", "y")]);
        let b = Bundle::read(&shipped, "9.9".into()).unwrap();
        let section = b.section("shop", &[".agents/skills".to_string()]);
        assert!(section.starts_with(START) && section.trim_end().ends_with(END));
        assert!(section.contains("## MageML 9.9"));
        assert!(section.contains("Project: shop. Skills: .agents/skills"));
        assert!(section.contains("| `alpha` | Does alpha. |"));
        assert!(section.contains("| `beta` | Does beta. |"));
        assert!(!section.contains("####"), "no areas, one table: {section}");
    }

    #[test]
    fn the_section_groups_the_skills_by_area_in_the_areas_order() {
        // 100 skills in one alphabetical table left an agent to scan every row.
        let shipped = temp("areas");
        bundle(&shipped, &[("alpha", "x"), ("beta", "y"), ("gamma", "z")]);
        std::fs::write(
            shipped.join("areas.yaml"),
            "- title: Build\n  skills: [gamma, alpha, no-such-skill]\n- title: Empty\n  skills: []\n",
        )
        .unwrap();
        let b = Bundle::read(&shipped, "9.9".into()).unwrap();
        let section = b.section("shop", &[".agents/skills".to_string()]);
        let at = |text: &str| {
            section
                .find(text)
                .unwrap_or_else(|| panic!("{text}: {section}"))
        };
        // The area's order, not the alphabet's; a skill no area names is still listed.
        assert!(at("#### Build") < at("| `gamma` |"));
        assert!(at("| `gamma` |") < at("| `alpha` |"));
        assert!(at("| `alpha` |") < at("#### Other"));
        assert!(at("#### Other") < at("| `beta` |"));
        assert!(!section.contains("Empty") && !section.contains("no-such-skill"));
        assert_eq!(section.matches("| Skill | What it does |").count(), 2);
    }

    #[test]
    fn a_manifest_of_one_folder_reads_as_several() {
        let old = r#"{"mageml": "0.9.2", "skills_dir": ".agents/skills",
                      "files": {"a/SKILL.md": "x"}}"#;
        let manifest = serde_json::from_str::<Manifest>(old).unwrap().upgraded();
        assert_eq!(manifest.skills[".agents/skills"]["a/SKILL.md"], "x");
        assert_eq!(manifest.instructions, ["AGENTS.md"]);
        let written = serde_json::to_string(&manifest).unwrap();
        assert!(!written.contains("skills_dir"), "{written}");
    }

    #[test]
    fn maintainer_skills_stay_out_of_the_bundle() {
        let dir = temp("dev");
        bundle(&dir, &[("mageml-one", "a"), ("mageml-dev-fix-bug", "b")]);
        let b = Bundle::read(&dir, "1".into()).unwrap();
        let names: Vec<&str> = b.skills.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["mageml-one"]);
    }

    #[test]
    fn a_dropped_instructions_file_keeps_the_users_text() {
        let text = format!("# Mine\n\n{START}\nours\n{END}\n\n## Also mine\n");
        assert_eq!(without_section(&text), "# Mine\n\n## Also mine\n");
        assert_eq!(without_section(&format!("{START}\nours\n{END}\n")), "");
        assert_eq!(without_section("# Mine\n"), "# Mine\n");
    }

    #[test]
    fn a_dropped_folder_loses_our_files_and_keeps_edited_ones() {
        let root = temp("clean");
        let skills = root.join(".old/skills");
        std::fs::create_dir_all(skills.join("a/references")).unwrap();
        std::fs::create_dir_all(skills.join("b")).unwrap();
        std::fs::write(skills.join("a/SKILL.md"), "a").unwrap();
        std::fs::write(skills.join("a/references/r.md"), "r").unwrap();
        std::fs::write(skills.join("b/SKILL.md"), "edited").unwrap();
        let recorded: Digests = [
            ("a/SKILL.md", sha256(b"a")),
            ("a/references/r.md", sha256(b"r")),
            ("b/SKILL.md", sha256(b"b")),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
        let kept = clean_folder(&skills, &recorded, false);
        assert_eq!(kept, ["b"]);
        assert!(!skills.join("a").exists(), "a should be gone");
        assert_eq!(
            std::fs::read_to_string(skills.join("b/SKILL.md")).unwrap(),
            "edited"
        );
    }

    #[test]
    fn copies_in_folders_not_recorded_are_strays() {
        let root = temp("strays");
        let shipped = temp("strays-bundle");
        bundle(&shipped, &[("mageml-one", "a")]);
        let b = Bundle::read(&shipped, "1".into()).unwrap();
        for folder in [".agents/skills", ".tool/skills"] {
            std::fs::create_dir_all(root.join(folder).join("mageml-one")).unwrap();
            std::fs::write(root.join(folder).join("mageml-one/SKILL.md"), "x").unwrap();
        }
        let found = strays(&root, &[".agents/skills".to_string()], &b);
        assert_eq!(found, [".tool/skills (1 skill)"]);
        let none = strays(
            &root,
            &[".agents/skills".to_string(), ".tool/skills".to_string()],
            &b,
        );
        assert!(none.is_empty(), "{none:?}");
    }

    #[test]
    fn crc32_and_the_zip_layout_follow_the_format() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        let archive = zip_stored(&[("a/SKILL.md".into(), b"hello".as_slice())]).unwrap();
        assert_eq!(&archive[..4], &0x0403_4b50u32.to_le_bytes());
        let end = archive.len() - 22;
        assert_eq!(&archive[end..end + 4], &0x0605_4b50u32.to_le_bytes());
        // One entry, and the stored bytes after the local header and its name.
        assert_eq!(archive[end + 10], 1);
        assert_eq!(&archive[30 + 10..30 + 15], b"hello");
    }

    #[test]
    fn digests_are_sha256() {
        assert_eq!(
            sha256(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
}
