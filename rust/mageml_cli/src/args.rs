//! The arguments of a native command: positionals, options with values and flags, as typer
//! reads them (`--name value` and `--name=value`). Anything else goes to the Python CLI,
//! which answers it as before.

use std::path::Path;

/// The words without `--project <path>` and `-p <path>`, and the path.
pub fn take_project(words: &[String]) -> (Vec<String>, Option<String>) {
    let mut kept = Vec::with_capacity(words.len());
    let mut project = None;
    let mut iter = words.iter();
    while let Some(word) = iter.next() {
        if word == "--" {
            kept.push(word.clone());
            kept.extend(iter.cloned());
            break;
        }
        if let Some(path) = word
            .strip_prefix("--project=")
            .or_else(|| word.strip_prefix("-p="))
        {
            project = Some(path.to_string());
        } else if word == "--project" || word == "-p" {
            match iter.next() {
                Some(path) => project = Some(path.clone()),
                // Without its value: Args::parse refuses the word.
                None => kept.push(word.clone()),
            }
        } else {
            kept.push(word.clone());
        }
    }
    (kept, project)
}

fn is_project(folder: &Path) -> bool {
    folder.join("metadata.yaml").is_file()
}

fn names_folder(word: &str) -> bool {
    Path::new(word).is_dir()
}

#[derive(Debug, Default)]
pub struct Args {
    positionals: Vec<String>,
    /// Every `--name value`, in order: an option given twice keeps both (`values`).
    values: Vec<(String, String)>,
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
                args.values.push((name.to_string(), value));
            } else if flags.contains(&name) && inline.is_none() {
                args.flags.push(name.to_string());
            } else {
                return None;
            }
        }
        Some(args)
    }

    /// Puts the project where the command takes it, its first argument: given there, with
    /// `--project`, or left out inside the project's folder. `required` and `total` count the
    /// command's other arguments. The Python CLI does the same (`mage_ai/cli/project_argument.py`).
    pub fn place_project(&mut self, project: Option<String>, required: usize, total: usize) {
        if let Some(project) = project {
            self.positionals.insert(0, project);
            return;
        }
        let given = self.positionals.len();
        let left_out = given <= required || (given <= total && !names_folder(&self.positionals[0]));
        if left_out && is_project(Path::new(".")) {
            self.positionals.insert(0, ".".into());
        }
    }

    pub fn positional(&self, index: usize) -> &str {
        self.positionals.get(index).map_or("", String::as_str)
    }

    pub fn positional_count(&self) -> usize {
        self.positionals.len()
    }

    /// The option's value; the last one when it was given more than once.
    pub fn value(&self, name: &str) -> Option<String> {
        self.values
            .iter()
            .rev()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.clone())
    }

    /// Every value of a repeatable option, in the order given.
    pub fn values(&self, name: &str) -> Vec<String> {
        self.values
            .iter()
            .filter(|(key, _)| key == name)
            .map(|(_, value)| value.clone())
            .collect()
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
    fn the_project_is_taken_wherever_it_was_given() {
        for given in ["--project shop 12", "12 --project=shop", "12 -p shop"] {
            let (rest, project) = take_project(&words(given));
            assert_eq!(rest, ["12"], "{given}");
            let mut args = Args::parse(&rest, &[], &[]).unwrap();
            args.place_project(project, 1, 1);
            assert_eq!((args.positional(0), args.positional(1)), ("shop", "12"));
        }
        // The crate's folder is no MageML project: nothing is put in its place.
        let mut args = Args::parse(&words("12"), &[], &[]).unwrap();
        args.place_project(None, 1, 1);
        assert_eq!(args.positional_count(), 1);
        let (rest, project) = take_project(&words("a -- --project x"));
        assert_eq!((rest.len(), project), (4, None));
        assert_eq!(take_project(&words("a --project")).0, ["a", "--project"]);
    }

    #[test]
    fn a_repeated_option_keeps_every_value() {
        let args = Args::parse(&words("shop --dir a --dir=b"), &["--dir"], &[]).unwrap();
        assert_eq!(args.values("--dir"), ["a", "b"]);
        assert_eq!(args.value("--dir").as_deref(), Some("b"));
        assert!(args.values("--other").is_empty());
    }

    #[test]
    fn unknown_or_incomplete_options_go_to_python() {
        assert!(Args::parse(&words("shop --nosuch"), &[], &[]).is_none());
        assert!(Args::parse(&words("shop --pipeline"), &["--pipeline"], &[]).is_none());
        assert!(Args::parse(&words("shop --json=1"), &[], &["--json"]).is_none());
    }
}
