//! `mage agents`: the guidance for coding agents that ships with `MageML`. The skills are in the
//! open Agent Skills format (a folder per skill with a `SKILL.md`), in the mage-ml package at
//! `mage_ai/agent_skills/skills`, so a project gets the ones of the `MageML` it runs. `install`
//! copies them to `.agents/skills/` and writes a section of `AGENTS.md` that says where they
//! are; `check` says whether a project's copies are those of the installed `MageML`.
//!
//! `.agents/mageml.json` records what was installed and each file's `SHA-256`, so an update
//! replaces only the files `MageML` wrote and leaves a skill the user edited as it is.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use yaml_rust2::YamlLoader;

use crate::args::Args;
use crate::{Outcome, fail, python, style};

/// Where the skills go, from the root of the repository or project.
const SKILLS_DIR: &str = ".agents/skills";
/// What `install` wrote, from the same root.
const MANIFEST: &str = ".agents/mageml.json";
/// The section of `AGENTS.md` `MageML` owns; the rest of the file is the user's.
const START: &str = "<!-- mageml-agents:start -->";
const END: &str = "<!-- mageml-agents:end -->";
/// For tests and checkouts: the folder that holds `skills/` and `project_agents.md`.
const BUNDLE_ENV: &str = "MAGE_AGENT_SKILLS";
/// The `MageML` version a bundle from `MAGE_AGENT_SKILLS` stands for.
const VERSION_ENV: &str = "MAGE_AGENT_SKILLS_VERSION";

/// The skills of the installed `MageML`.
#[derive(Debug)]
struct Bundle {
    version: String,
    template: String,
    skills: Vec<Skill>,
}

#[derive(Debug)]
struct Skill {
    name: String,
    description: String,
    /// Paths from the skill's folder, with their bytes.
    files: BTreeMap<String, Vec<u8>>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Manifest {
    mageml: String,
    skills_dir: String,
    /// `<skill>/<path>` to the `SHA-256` of what was written.
    files: BTreeMap<String, String>,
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
    /// The bundle in `folder`: `skills/<name>/SKILL.md` and `project_agents.md`.
    fn read(folder: &Path, version: String) -> Result<Bundle, String> {
        let template = std::fs::read_to_string(folder.join("project_agents.md"))
            .map_err(|e| format!("{}: {e}", folder.join("project_agents.md").display()))?;
        let skills_folder = folder.join("skills");
        let mut names: Vec<PathBuf> = std::fs::read_dir(&skills_folder)
            .map_err(|e| format!("{}: {e}", skills_folder.display()))?
            .filter_map(|entry| entry.ok().map(|e| e.path()))
            .filter(|path| path.join("SKILL.md").is_file())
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

    /// The `AGENTS.md` section for a project at `project` (from the root), skills in `skills_dir`.
    fn section(&self, project: &str, skills_dir: &str) -> String {
        let rows = self.skills.iter().fold(String::new(), |mut rows, skill| {
            let _ = writeln!(
                rows,
                "| `{}` | {} |",
                skill.name,
                first_sentence(&skill.description)
            );
            rows
        });
        let body = self
            .template
            .replace("{{version}}", &self.version)
            .replace("{{project}}", project)
            .replace("{{skills_dir}}", skills_dir)
            .replace("{{skills}}", rows.trim_end());
        format!("{START}\n{}\n{END}\n", body.trim())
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

/// The project, the root that gets `AGENTS.md`, and the skills folder from the root.
struct Place {
    project: PathBuf,
    root: PathBuf,
    skills_dir: String,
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
    let skills_dir = args
        .value("--skills-dir")
        .unwrap_or_else(|| SKILLS_DIR.into())
        .trim_end_matches('/')
        .to_string();
    if Path::new(&skills_dir).is_absolute() || skills_dir.split('/').any(|part| part == "..") {
        return Err(fail(
            2,
            "--skills-dir is a folder inside the root, such as .agents/skills.",
        ));
    }
    Ok(Place {
        project,
        root,
        skills_dir,
    })
}

fn read_manifest(root: &Path) -> Option<Manifest> {
    let text = std::fs::read_to_string(root.join(MANIFEST)).ok()?;
    serde_json::from_str(&text).ok()
}

/// A skill's state in the project, against the shipped one and what the manifest recorded.
fn skill_state(skill: &Skill, folder: &Path, manifest: &Manifest) -> State {
    let mut any_present = false;
    let mut outdated = false;
    for (path, shipped) in &skill.files {
        let Ok(present) = std::fs::read(folder.join(path)) else {
            outdated = true;
            continue;
        };
        any_present = true;
        let digest = sha256(&present);
        let recorded = manifest.files.get(&format!("{}/{path}", skill.name));
        if recorded != Some(&digest) {
            // Not what MageML wrote: the user's (or there before the first install).
            return State::Edited;
        }
        if digest != sha256(shipped) {
            outdated = true;
        }
    }
    // A file the manifest recorded for this skill that is gone from the bundle.
    let prefix = format!("{}/", skill.name);
    if manifest
        .files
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
fn retired<'a>(manifest: &'a Manifest, bundle: &Bundle) -> Vec<&'a str> {
    let mut names: Vec<&str> = manifest
        .files
        .keys()
        .filter_map(|key| key.split('/').next())
        .filter(|name| bundle.skills.iter().all(|s| s.name != *name))
        .collect();
    names.dedup();
    names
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
            .skills
            .iter()
            .map(|s| serde_json::json!({"name": s.name, "description": s.description}))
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
    for skill in &bundle.skills {
        let _ = writeln!(
            out,
            "  {}  {}",
            style::bold(&format!("{:<width$}", skill.name)),
            first_sentence(&skill.description)
        );
    }
    out.push_str(&style::dim(
        "mage agents install puts them in a project, with a section of AGENTS.md.\n",
    ));
    Ok(out)
}

/// An install in progress: the new manifest, the tallies and the skills left as edited.
struct Installer<'a> {
    old: &'a Manifest,
    skills_root: PathBuf,
    force: bool,
    manifest: Manifest,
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
        self.manifest.files.extend(
            self.old
                .files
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
            for path in self
                .old
                .files
                .keys()
                .filter_map(|k| k.strip_prefix(&prefix))
            {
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
            self.manifest
                .files
                .insert(format!("{}/{path}", skill.name), sha256(bytes));
        }
        Ok(())
    }

    /// A skill an older `MageML` installed and this one does not ship: removed unless edited.
    fn retire(&mut self, name: &str) {
        let prefix = format!("{name}/");
        let edited = self
            .old
            .files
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

/// Writes `MageML`'s section of `AGENTS.md`: created, updated or unchanged.
fn write_agents_md(path: &Path, section: &str) -> Result<&'static str, Outcome> {
    let existing = std::fs::read_to_string(path).ok();
    let updated = with_section(existing.as_deref(), section);
    let state = match &existing {
        Some(text) if *text == updated => return Ok("unchanged"),
        Some(_) => "updated",
        None => "created",
    };
    std::fs::write(path, &updated).map_err(|e| write_error(path, &e))?;
    Ok(state)
}

pub fn install(args: &Args) -> Result<String, Outcome> {
    let place = place(args, "agents install")?;
    let bundle = Bundle::installed()?;
    let old = read_manifest(&place.root)
        // A moved skills folder: the old digests are of files elsewhere.
        .filter(|old| old.skills_dir.is_empty() || old.skills_dir == place.skills_dir)
        .unwrap_or_default();
    let mut installer = Installer {
        old: &old,
        skills_root: place.root.join(&place.skills_dir),
        force: args.flag("--force"),
        manifest: Manifest {
            mageml: bundle.version.clone(),
            skills_dir: place.skills_dir.clone(),
            files: BTreeMap::new(),
        },
        counts: BTreeMap::new(),
        kept: Vec::new(),
    };
    for skill in &bundle.skills {
        installer.skill(skill)?;
    }
    for name in retired(&old, &bundle) {
        installer.retire(name);
    }
    let json =
        serde_json::to_string_pretty(&installer.manifest).expect("manifest serializes") + "\n";
    write_file(&place.root.join(MANIFEST), json.as_bytes())?;
    let agents_md = place.root.join("AGENTS.md");
    let agents_state = write_agents_md(
        &agents_md,
        &bundle.section(&relative(&place.project, &place.root), &place.skills_dir),
    )?;

    let here = std::env::current_dir().unwrap_or_default();
    let mut out = format!(
        "{} MageML {} skills in {}: {}\n",
        style::status_as("✔", "completed"),
        bundle.version,
        relative(&installer.skills_root, &here),
        installer.summary()
    );
    let _ = writeln!(
        out,
        "  AGENTS.md {agents_state}: {}",
        relative(&agents_md, &here)
    );
    if !installer.kept.is_empty() {
        let _ = writeln!(
            out,
            "  {} kept as you edited them: {} (--force replaces them)",
            installer.kept.len(),
            installer.kept.join(", ")
        );
    }
    Ok(out)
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
    let skills_root = place.root.join(&manifest.skills_dir);
    let mut states: Vec<(String, State)> = bundle
        .skills
        .iter()
        .map(|skill| {
            (
                skill.name.clone(),
                skill_state(skill, &skills_root.join(&skill.name), &manifest),
            )
        })
        .collect();
    states.extend(
        retired(&manifest, &bundle)
            .into_iter()
            .map(|name| (name.to_string(), State::Retired)),
    );
    let section = bundle.section(&relative(&place.project, &place.root), &manifest.skills_dir);
    let agents_current = std::fs::read_to_string(place.root.join("AGENTS.md"))
        .is_ok_and(|text| text.contains(&section));
    let all_current = agents_current && states.iter().all(|(_, s)| *s == State::Current);

    let out = if args.flag("--json") {
        let skills: BTreeMap<_, _> = states.iter().map(|(n, s)| (n.clone(), *s)).collect();
        let value = serde_json::json!({
            "mageml": bundle.version,
            "installed_by": manifest.mageml,
            "current": all_current,
            "agents_md": if agents_current { "current" } else { "outdated" },
            "skills": skills,
        });
        serde_json::to_string_pretty(&value).expect("check serializes") + "\n"
    } else {
        let mut out = String::new();
        if all_current {
            let _ = writeln!(
                out,
                "{} The project's {} and AGENTS.md are MageML {}'s.",
                style::status_as("✔", "completed"),
                count(states.len(), "skill"),
                bundle.version
            );
        } else {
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
            for (name, state) in states.iter().filter(|(_, s)| *s != State::Current) {
                let _ = writeln!(out, "  {:<10} {name}", state.word());
            }
            if !agents_current {
                let _ = writeln!(out, "  {:<10} AGENTS.md section", "outdated");
            }
            out.push_str(&style::dim(
                "mage agents install updates them; edited skills stay unless --force.\n",
            ));
        }
        out
    };
    crate::print(&out);
    Err(Outcome::Exit(i32::from(!all_current)))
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
        let empty = Manifest::default();
        assert_eq!(skill_state(skill, &folder, &empty), State::Missing);

        // Written by MageML, as shipped.
        std::fs::create_dir_all(folder.join("references")).unwrap();
        let mut manifest = Manifest::default();
        for (path, bytes) in &skill.files {
            std::fs::write(folder.join(path), bytes).unwrap();
            manifest.files.insert(format!("one/{path}"), sha256(bytes));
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
        let section = b.section("shop", ".agents/skills");
        assert!(section.starts_with(START) && section.trim_end().ends_with(END));
        assert!(section.contains("## MageML 9.9"));
        assert!(section.contains("Project: shop. Skills: .agents/skills"));
        assert!(section.contains("| `alpha` | Does alpha. |"));
        assert!(section.contains("| `beta` | Does beta. |"));
    }

    #[test]
    fn digests_are_sha256() {
        assert_eq!(
            sha256(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
}
