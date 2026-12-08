//! `mage completions bash|zsh|fish`: shell completion of commands, subcommands and options,
//! from the command reference (commands.json), so it never lags the commands.
//!
//!     mage completions bash > ~/.local/share/bash-completion/completions/mage
//!     mage completions zsh > "${fpath[1]}/_mage"
//!     mage completions fish > ~/.config/fish/completions/mage.fish

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use crate::args::Args;
use crate::reference::reference;
use crate::{Outcome, fail};

/// For each typed path ("" is the start), the words that may follow it.
fn table() -> BTreeMap<String, BTreeSet<String>> {
    let mut next: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for command in &reference().commands {
        if command.hidden {
            continue;
        }
        let words: Vec<&str> = command.path.split(' ').collect();
        for depth in 0..words.len() {
            next.entry(words[..depth].join(" "))
                .or_default()
                .insert(words[depth].to_string());
        }
        let options = next.entry(command.path.clone()).or_default();
        for param in command.params.iter().filter(|p| p.kind == "option") {
            for name in param.name.split(", ") {
                options.insert(name.to_string());
            }
        }
        options.insert("--help".into());
    }
    next
}

fn quote(word: &str) -> String {
    format!("'{}'", word.replace('\'', "'\\''"))
}

fn bash() -> String {
    let mut cases = String::new();
    for (path, words) in table() {
        let joined: Vec<&str> = words.iter().map(String::as_str).collect();
        let _ = writeln!(
            cases,
            "    {}) echo {} ;;",
            quote(&path),
            quote(&joined.join(" "))
        );
    }
    format!(
        r#"# mage completions for bash (and zsh with bashcompinit), written by mage completions.
_mage_words() {{
  case "$1" in
{cases}  esac
}}
_mage() {{
  local cur="${{COMP_WORDS[COMP_CWORD]}}" path="" candidate i
  for ((i = 1; i < COMP_CWORD; i++)); do
    candidate="${{path:+$path }}${{COMP_WORDS[i]}}"
    if [[ -n "$(_mage_words "$candidate")" ]]; then path="$candidate"; fi
  done
  COMPREPLY=($(compgen -W "$(_mage_words "$path")" -- "$cur"))
}}
complete -o default -F _mage mage mage-cli
"#
    )
}

fn zsh() -> String {
    format!(
        "#compdef mage mage-cli\n# mage completions for zsh, written by mage completions.\n\
         autoload -U +X bashcompinit && bashcompinit\n{}",
        bash()
    )
}

fn fish() -> String {
    let mut out = String::from("# mage completions for fish, written by mage completions.\n");
    out.push_str("complete -c mage -f\ncomplete -c mage-cli -f\n");
    for (path, words) in table() {
        let condition = if path.is_empty() {
            "__fish_use_subcommand".to_string()
        } else {
            let last = path.rsplit(' ').next().unwrap_or_default();
            format!("__fish_seen_subcommand_from {last}")
        };
        for word in words {
            for program in ["mage", "mage-cli"] {
                if let Some(long) = word.strip_prefix("--") {
                    let _ = writeln!(
                        out,
                        "complete -c {program} -n {} -l {}",
                        quote(&condition),
                        quote(long)
                    );
                } else if let Some(short) = word.strip_prefix('-') {
                    let _ = writeln!(
                        out,
                        "complete -c {program} -n {} -s {}",
                        quote(&condition),
                        quote(short)
                    );
                } else {
                    let _ = writeln!(
                        out,
                        "complete -c {program} -n {} -a {}",
                        quote(&condition),
                        quote(&word)
                    );
                }
            }
        }
    }
    out
}

pub fn completions(args: &Args) -> Result<String, Outcome> {
    match args.positional(0) {
        "bash" => Ok(bash()),
        "zsh" => Ok(zsh()),
        "fish" => Ok(fish()),
        other => Err(fail(
            2,
            &format!(
                "The shell is bash, zsh or fish{}.",
                if other.is_empty() {
                    String::new()
                } else {
                    format!(", not {other}")
                }
            ),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_table_has_commands_subcommands_and_options() {
        let table = table();
        assert!(table[""].contains("workers"));
        assert!(table["workers"].contains("list"));
        assert!(table["triggers list"].contains("--pipeline"));
        assert!(table["triggers list"].contains("--help"));
    }
}
