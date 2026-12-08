//! The arguments of a native command: positionals, options with values and flags, as typer
//! reads them (`--name value` and `--name=value`). Anything else goes to the Python CLI,
//! which answers it as before.

use std::collections::HashMap;

#[derive(Debug, Default)]
pub struct Args {
    positionals: Vec<String>,
    values: HashMap<String, String>,
    flags: Vec<String>,
}

impl Args {
    /// None when an option is unknown or lacks its value: the Python CLI then answers.
    pub fn parse(words: &[String], valued: &[&str], flags: &[&str]) -> Option<Args> {
        let mut args = Args::default();
        let mut iter = words.iter();
        let mut only_positionals = false;
        while let Some(word) = iter.next() {
            // A short flag (-f): known ones only.
            if !only_positionals && word.len() == 2 && word.starts_with('-') && word != "--" {
                if flags.contains(&word.as_str()) {
                    args.flags.push(word.clone());
                    continue;
                }
                return None;
            }
            if only_positionals || !word.starts_with("--") {
                if word == "--" && !only_positionals {
                    only_positionals = true;
                    continue;
                }
                args.positionals.push(word.clone());
                continue;
            }
            if word == "--" {
                only_positionals = true;
                continue;
            }
            let (name, inline) = match word.split_once('=') {
                Some((name, value)) => (name, Some(value.to_string())),
                None => (word.as_str(), None),
            };
            if valued.contains(&name) {
                let value = match inline {
                    Some(value) => value,
                    None => iter.next()?.clone(),
                };
                args.values.insert(name.to_string(), value);
            } else if flags.contains(&name) && inline.is_none() {
                args.flags.push(name.to_string());
            } else {
                return None;
            }
        }
        Some(args)
    }

    pub fn positional(&self, index: usize) -> &str {
        self.positionals
            .get(index)
            .map(String::as_str)
            .unwrap_or("")
    }

    pub fn positional_count(&self) -> usize {
        self.positionals.len()
    }

    pub fn value(&self, name: &str) -> Option<String> {
        self.values.get(name).cloned()
    }

    pub fn flag(&self, name: &str) -> bool {
        self.flags.iter().any(|f| f == name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(text: &str) -> Vec<String> {
        text.split_whitespace().map(str::to_string).collect()
    }

    #[test]
    fn options_flags_and_positionals() {
        let args = Args::parse(
            &words("shop --pipeline=sales --json --status active"),
            &["--pipeline", "--status"],
            &["--json"],
        )
        .unwrap();
        assert_eq!(args.positional(0), "shop");
        assert_eq!(args.value("--pipeline").as_deref(), Some("sales"));
        assert_eq!(args.value("--status").as_deref(), Some("active"));
        assert!(args.flag("--json"));
    }

    #[test]
    fn unknown_or_incomplete_options_go_to_python() {
        assert!(Args::parse(&words("shop --nosuch"), &[], &[]).is_none());
        assert!(Args::parse(&words("shop --pipeline"), &["--pipeline"], &[]).is_none());
        assert!(Args::parse(&words("shop --json=1"), &[], &["--json"]).is_none());
    }
}
