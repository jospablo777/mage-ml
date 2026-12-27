//! The command reference of the Python CLI (commands.json, written by
//! `scripts/cli/write_commands_json.py` from `mage_ai/cli/reference.py`). Help printed from it
//! is the Python CLI's text, byte for byte (`mage_ai/tests/cli/test_rust_cli.py` compares
//! every command).

use crate::style::pad;
use serde::Deserialize;
use std::sync::OnceLock;

#[derive(Debug, Deserialize)]
pub struct Reference {
    pub version: u32,
    pub pages: Vec<Page>,
    pub commands: Vec<Command>,
}

#[derive(Debug, Deserialize)]
pub struct Page {
    pub slug: String,
    pub title: String,
    #[allow(dead_code)]
    pub description: String,
}

#[derive(Debug, Deserialize)]
pub struct Command {
    pub path: String,
    pub page: Option<String>,
    pub hidden: bool,
    pub purpose: String,
    pub paragraphs: Vec<String>,
    pub usage: String,
    pub params: Vec<Param>,
    pub examples: Vec<Example>,
}

#[derive(Debug, Deserialize)]
pub struct Param {
    pub name: String,
    pub kind: String,
    pub help: String,
    pub default: Option<String>,
    pub required: bool,
}

#[derive(Debug, Deserialize)]
pub struct Example {
    pub title: String,
    pub run: String,
    pub output: String,
}

/// The format of commands.json this binary reads.
const FORMAT: u32 = 1;

static REFERENCE: OnceLock<Reference> = OnceLock::new();

pub fn reference() -> &'static Reference {
    REFERENCE.get_or_init(|| {
        let reference: Reference = serde_json::from_str(include_str!("../commands.json"))
            .expect("commands.json is written by scripts/cli/write_commands_json.py");
        assert_eq!(
            reference.version, FORMAT,
            "commands.json is of another format"
        );
        reference
    })
}

impl Command {
    /// Its positional arguments, in order.
    pub fn arguments(&self) -> Vec<&Param> {
        self.params
            .iter()
            .filter(|p| p.kind == "argument")
            .collect()
    }
}

impl Reference {
    pub fn find(&self, path: &str) -> Option<&Command> {
        self.commands.iter().find(|command| command.path == path)
    }

    /// Whether `words` start a group of commands (`workers`, `r`), not a command.
    pub fn is_group(&self, words: &[&str]) -> bool {
        let prefix = format!("{} ", words.join(" "));
        !words.is_empty() && self.commands.iter().any(|c| c.path.starts_with(&prefix))
    }

    /// The longest command path that `words` start with.
    pub fn longest_command(&self, words: &[&str]) -> Option<(&Command, usize)> {
        (1..=words.len())
            .rev()
            .find_map(|n| self.find(&words[..n].join(" ")).map(|c| (c, n)))
    }

    /// Paths of commands close to a mistyped first word, as `mage help` suggests them.
    pub fn close_to(&self, first: &str) -> Vec<&str> {
        let starting: Vec<&str> = self
            .commands
            .iter()
            .map(|c| c.path.as_str())
            .filter(|p| p.starts_with(first))
            .collect();
        if !starting.is_empty() {
            return starting;
        }
        self.commands
            .iter()
            .map(|c| c.path.as_str())
            .filter(|p| p.contains(first))
            .collect()
    }
}

/// A purpose in at most `width` characters, cut at a word with an ellipsis, as `short()` in
/// `mage_ai/cli/reference.py`.
fn short(text: &str, width: usize) -> String {
    if text.chars().count() <= width {
        return text.to_string();
    }
    let mut cut: String = text.chars().take(width - 1).collect();
    if let Some(space) = cut.rfind(' ') {
        cut.truncate(space);
    }
    let kept = cut.trim_end_matches([' ', ',', ';', ':', '(']);
    format!("{kept}…")
}

/// `mage help` without a command: every command by group with its purpose.
pub fn listing(reference: &Reference) -> String {
    let mut lines: Vec<String> = Vec::new();
    for page in &reference.pages {
        let members: Vec<&Command> = reference
            .commands
            .iter()
            .filter(|c| c.page.as_deref() == Some(page.slug.as_str()) && !c.hidden)
            .collect();
        if members.is_empty() {
            continue;
        }
        lines.push(String::new());
        lines.push(page.title.clone());
        for item in members {
            lines.push(format!(
                "  {} {}",
                pad(&item.path, 28),
                short(&item.purpose, 90)
            ));
        }
    }
    lines.push(String::new());
    lines.push(
        "mage help <command> shows one, as `mage <command> --help` does, with examples."
            .to_string(),
    );
    lines.join("\n") + "\n"
}

/// The commands of a group (`mage workers --help`).
pub fn group_listing(reference: &Reference, group: &str) -> String {
    let prefix = format!("{group} ");
    let mut lines = vec![
        format!("mage {group}"),
        String::new(),
        "Commands:".to_string(),
    ];
    for item in reference
        .commands
        .iter()
        .filter(|c| c.path.starts_with(&prefix) && !c.hidden)
    {
        lines.push(format!(
            "  {} {}",
            pad(&item.path, 28),
            short(&item.purpose, 90)
        ));
    }
    lines.push(String::new());
    lines.push("mage help <command> shows one, with examples.".to_string());
    lines.join("\n") + "\n"
}

/// Python's `str.rstrip()`: trailing whitespace off.
fn rstrip(text: &str) -> &str {
    text.trim_end_matches(char::is_whitespace)
}

/// One command's reference, as `mage help <command>` prints it.
pub fn text(command: &Command) -> String {
    let mut lines: Vec<String> = vec![format!("mage {}", command.path), String::new()];
    lines.extend(command.paragraphs.iter().cloned());
    lines.push(String::new());
    lines.push(format!("Usage: {}", command.usage));
    for (title, kind) in [("Arguments", "argument"), ("Options", "option")] {
        let params: Vec<&Param> = command.params.iter().filter(|p| p.kind == kind).collect();
        if params.is_empty() {
            continue;
        }
        lines.push(String::new());
        lines.push(format!("{title}:"));
        for param in params {
            let mut extra = Vec::new();
            if param.required {
                extra.push("required".to_string());
            }
            if let Some(default) = &param.default {
                extra.push(format!("default {default}"));
            }
            let suffix = if extra.is_empty() {
                String::new()
            } else {
                format!(" ({})", extra.join(", "))
            };
            let line = format!("  {}  {}{}", param.name, param.help, suffix);
            lines.push(rstrip(&line).to_string());
        }
    }
    for example in &command.examples {
        lines.push(String::new());
        lines.push(format!("Example: {}", example.title));
        lines.push(format!("  $ {}", example.run));
        for line in rstrip(&example.output).lines() {
            lines.push(format!("  {line}"));
        }
    }
    rstrip(&lines.join("\n")).to_string() + "\n"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reference_loads_and_names_the_commands() {
        let reference = reference();
        assert_eq!(reference.version, 1);
        assert!(reference.find("run").is_some());
        assert!(reference.find("workers list").is_some());
        assert!(reference.is_group(&["workers"]));
        assert!(!reference.is_group(&["run"]));
    }

    #[test]
    fn the_longest_command_wins() {
        let reference = reference();
        let (command, used) = reference
            .longest_command(&["workers", "list", "extra"])
            .unwrap();
        assert_eq!((command.path.as_str(), used), ("workers list", 2));
        assert!(reference.longest_command(&["nosuch"]).is_none());
    }

    #[test]
    fn padding_counts_characters_not_bytes() {
        assert_eq!(pad("é", 3), "é  ");
        assert_eq!(short("ééé", 3), "ééé");
        assert_eq!(short("one two three", 10), "one two…");
        assert_eq!(short("one, two", 7), "one…");
        assert_eq!(short("abcdefghij", 5), "abcd…");
    }
}
