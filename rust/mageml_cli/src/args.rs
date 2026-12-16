//! The arguments of a native command: positionals, options with values and flags, as typer
//! reads them (`--name value` and `--name=value`). Anything else goes to the Python CLI,
//! which answers it as before.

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
