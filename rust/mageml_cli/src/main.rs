//! `mage`: the MageML command line (CLI_RUST.md). It prints help and runs the commands
//! that read state (triggers, runs, logs, health) itself, without starting Python; every
//! other command goes to the Python CLI with its arguments unchanged.

mod python;
mod reference;

use std::ffi::OsString;
use std::io::Write;
use std::process::ExitCode;

use reference::{group_listing, listing, reference, text};

/// Commands this binary runs itself. The rest are the Python CLI's.
const NATIVE: &[&str] = &["help"];

fn print(out: &str) -> i32 {
    let mut stdout = std::io::stdout().lock();
    // A closed pipe (`mage help | head`) is not an error of the command.
    let _ = stdout.write_all(out.as_bytes());
    let _ = stdout.flush();
    0
}

/// `mage help [command...]`, as the Python CLI's help command answers.
fn help(words: &[&str]) -> i32 {
    let reference = reference();
    if words.is_empty() {
        return print(&listing(reference));
    }
    let path = words.join(" ");
    if let Some(command) = reference.find(&path) {
        return print(&text(command));
    }
    let close = reference.close_to(words[0]);
    let hint = if close.is_empty() {
        String::new()
    } else {
        format!(
            " Did you mean: {}?",
            close.iter().take(5).copied().collect::<Vec<_>>().join(", ")
        )
    };
    print(&format!(
        "No command mage {path}.{hint} mage help lists them all.\n"
    ));
    2
}

/// The words before the first option or `--`: the command's path and its arguments.
fn leading_words(args: &[String]) -> Vec<&str> {
    args.iter()
        .take_while(|a| !a.starts_with('-'))
        .map(String::as_str)
        .collect()
}

fn run(args: Vec<OsString>) -> i32 {
    // Arguments that are not UTF-8 belong to a Python command: pass them on as they are.
    let Some(text_args) = args
        .iter()
        .map(|a| a.to_str().map(str::to_string))
        .collect::<Option<Vec<String>>>()
    else {
        return python::hand_over(&args);
    };
    if text_args.is_empty() {
        return print(&listing(reference()));
    }
    if text_args[0] == "--cli-version" {
        return print(&format!("mage-cli {}\n", env!("CARGO_PKG_VERSION")));
    }
    let before_separator: Vec<&String> = text_args.iter().take_while(|a| *a != "--").collect();
    let words = leading_words(&text_args);
    // `mage <command> --help`: the reference, as `mage help <command>` prints it.
    if before_separator.iter().any(|a| *a == "--help") {
        let reference = reference();
        if let Some((command, _)) = reference.longest_command(&words) {
            return print(&text(command));
        }
        if reference.is_group(&words) {
            return print(&group_listing(reference, &words.join(" ")));
        }
        if words.is_empty() {
            return print(&listing(reference));
        }
    }
    if NATIVE.contains(&text_args[0].as_str()) {
        let rest: Vec<&str> = text_args[1..].iter().map(String::as_str).collect();
        return help(&rest);
    }
    python::hand_over(&args)
}

fn main() -> ExitCode {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let code = run(args);
    ExitCode::from(u8::try_from(code).unwrap_or(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leading_words_stop_at_the_first_option() {
        let args: Vec<String> = ["workers", "list", "--json", "x"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(leading_words(&args), ["workers", "list"]);
    }
}
