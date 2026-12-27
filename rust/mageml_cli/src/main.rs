//! `mage`: the `MageML` command line (`CLI_RUST.md`). It prints help and runs the commands
//! that read state (triggers, runs, logs, health) itself, without starting Python; every
//! other command goes to the Python CLI with its arguments unchanged.

mod agents;
mod args;
mod completions;
mod db;
mod health;
mod pg_tls;
mod pipelines;
mod project;
mod python;
mod reference;
mod runs;
mod schedule;
mod style;
mod system;
mod triggers;
mod tui;

use std::ffi::OsString;
use std::io::Write;
use std::process::ExitCode;

use reference::{group_listing, listing, reference, text};

/// Commands this binary runs itself. The rest are the Python CLI's.
const NATIVE: &[&str] = &["help"];
/// The first words of the commands `native()` answers, with help.
const NATIVE_TOP: &[&str] = &[
    "help",
    "agents",
    "triggers",
    "runs",
    "logs",
    "health",
    "status",
    "doctor",
    "config",
    "completions",
    "pipelines",
    "tui",
];

/// How a native command ended when it printed nothing to stdout.
#[derive(Debug)]
pub enum Outcome {
    /// It needs Python (a setting only Python resolves, an option this binary does not
    /// know): the Python CLI answers the whole command. Why, with `MAGE_CLI_DEBUG=1`.
    Python(String),
    /// It failed; the message is printed to stderr.
    Exit(i32),
}

/// Prints an error, as the Python CLI does (stderr), and ends with its code.
#[must_use]
pub fn fail(code: i32, message: &str) -> Outcome {
    style::error(message);
    Outcome::Exit(code)
}

/// The project at `given`.
///
/// # Errors
///
/// [`Outcome::Exit`] with 4 when there is no folder, [`Outcome::Python`] when only Python
/// resolves its settings.
pub fn open_project(given: &str) -> Result<project::Project, Outcome> {
    use project::ProjectError;
    project::Project::open(given).map_err(|error| match error {
        ProjectError::NotFound(path) => fail(4, &format!("No project at {}.", path.display())),
        ProjectError::NeedsPython(why) | ProjectError::Unsupported(why) => Outcome::Python(why),
    })
}

type Handler = fn(&args::Args) -> Result<String, Outcome>;

/// A command this binary answers: its path, the options that take a value, its flags.
struct Native {
    path: &'static str,
    valued: &'static [&'static str],
    flags: &'static [&'static str],
    run: Handler,
}

const JSON: &[&str] = &["--json"];

/// Every native command. An option not listed sends the command to the Python CLI.
const COMMANDS: &[Native] = &[
    Native {
        path: "agents list",
        valued: &[],
        flags: JSON,
        run: agents::list,
    },
    Native {
        path: "agents install",
        valued: &["--root", "--skills-dir", "--instructions-file"],
        flags: &["--force"],
        run: agents::install,
    },
    Native {
        path: "agents pack",
        valued: &["--out"],
        flags: &[],
        run: agents::pack,
    },
    Native {
        path: "agents check",
        valued: &["--root"],
        flags: JSON,
        run: agents::check,
    },
    Native {
        path: "triggers list",
        valued: &["--pipeline", "--status", "--type"],
        flags: JSON,
        run: triggers::list,
    },
    Native {
        path: "triggers show",
        valued: &["--pipeline"],
        flags: JSON,
        run: triggers::show,
    },
    Native {
        path: "runs list",
        valued: &["--pipeline", "--status", "--trigger", "--limit"],
        flags: JSON,
        run: runs::list,
    },
    Native {
        path: "runs show",
        valued: &[],
        flags: JSON,
        run: runs::show,
    },
    Native {
        path: "runs wait",
        valued: &["--timeout"],
        flags: &[],
        run: runs::wait,
    },
    Native {
        path: "logs",
        valued: &["--block", "--level", "--grep", "--tail"],
        flags: &["--follow", "-f", "--json"],
        run: runs::logs,
    },
    Native {
        path: "status",
        valued: &["--port"],
        flags: JSON,
        run: system::status,
    },
    Native {
        path: "doctor",
        valued: &[],
        flags: &["--json", "--fix"],
        run: system::doctor,
    },
    Native {
        path: "config",
        valued: &[],
        flags: JSON,
        run: system::config,
    },
    Native {
        path: "completions",
        valued: &[],
        flags: &[],
        run: completions::completions,
    },
    Native {
        path: "pipelines list",
        valued: &[],
        flags: JSON,
        run: pipelines::list,
    },
    Native {
        path: "pipelines graph",
        valued: &[],
        flags: &["--status", "--json"],
        run: pipelines::graph,
    },
    Native {
        path: "pipelines show",
        valued: &["--port"],
        flags: JSON,
        run: pipelines::show,
    },
    Native {
        path: "pipelines validate",
        valued: &[],
        flags: &[],
        run: pipelines::validate,
    },
    Native {
        path: "tui",
        valued: &[],
        flags: &["--light"],
        run: tui::command,
    },
    Native {
        path: "health",
        valued: &[],
        flags: &["--once", "--json", "--light"],
        run: health::health,
    },
];

/// A native command: its words after the command's path.
fn native(path: &str, rest: &[String]) -> Option<Result<String, Outcome>> {
    let command = COMMANDS.iter().find(|command| command.path == path)?;
    let arguments = reference().find(path).map(reference::Command::arguments);
    // The commands that take a project take it first.
    let others = arguments
        .filter(|a| a.first().is_some_and(|p| p.name == "project_path"))
        .map(|a| (a[1..].iter().filter(|p| p.required).count(), a.len() - 1));
    let (words, project) = match others {
        Some(_) => args::take_project(rest),
        None => (rest.to_vec(), None),
    };
    let Some(mut parsed) = args::Args::parse(&words, command.valued, command.flags) else {
        return Some(Err(Outcome::Python("an option".into())));
    };
    if let Some((required, total)) = others {
        parsed.place_project(project, required, total);
    }
    Some((command.run)(&parsed))
}

/// Writes to stdout. A closed pipe (`mage help | head`) is not an error of the command.
pub fn print(out: &str) {
    let mut stdout = std::io::stdout().lock();
    let _ = stdout.write_all(out.as_bytes());
    let _ = stdout.flush();
}

/// Prints the answer of a command that succeeded: exit code 0.
fn answer(out: &str) -> i32 {
    print(out);
    0
}

/// `mage help [command...]`, as the Python CLI's help command answers.
fn help(words: &[&str]) -> i32 {
    let reference = reference();
    if words.is_empty() {
        return answer(&style::help_text(&listing(reference)));
    }
    let path = words.join(" ");
    if let Some(command) = reference.find(&path) {
        return answer(&style::help_text(&text(command)));
    }
    if reference.is_group(words) {
        return answer(&style::help_text(&group_listing(reference, &path)));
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

/// `mage triggers shw`: a word that is no command of a group (commands.json lists them all,
/// from the same release). The error names the close ones and links the group's docs, exit 2
/// as a usage error, without starting Python.
fn unknown_subcommand(words: &[&str]) -> Option<i32> {
    let reference = reference();
    if words.len() < 2 || reference.longest_command(words).is_some() {
        return None;
    }
    let depth = (1..words.len())
        .rev()
        .find(|&n| reference.is_group(&words[..n]))?;
    let group = words[..depth].join(" ");
    let prefix = format!("{group} ");
    let mut names: Vec<String> = reference
        .commands
        .iter()
        .filter(|c| !c.hidden)
        .filter_map(|c| c.path.strip_prefix(&prefix))
        .filter_map(|rest| rest.split(' ').next())
        .map(str::to_string)
        .collect();
    let mut seen = std::collections::HashSet::new();
    names.retain(|name| seen.insert(name.clone()));
    let wanted = words[depth];
    let close = style::close_names(wanted, &names);
    let hint = if close.is_empty() {
        format!(" Its commands: {}.", names.join(", "))
    } else {
        format!(" Did you mean: {}?", close.join(", "))
    };
    style::set_command(&group);
    style::error(&format!("No command {wanted}.{hint}"));
    Some(2)
}

/// The words before the first option or `--`: the command's path and its arguments.
fn leading_words(args: &[String]) -> Vec<&str> {
    args.iter()
        .take_while(|a| !a.starts_with('-'))
        .map(String::as_str)
        .collect()
}

fn run(args: &[OsString]) -> i32 {
    // Arguments that are not UTF-8 belong to a Python command: pass them on as they are.
    let Some(text_args) = args
        .iter()
        .map(|a| a.to_str().map(str::to_string))
        .collect::<Option<Vec<String>>>()
    else {
        return python::hand_over(args);
    };
    if text_args.is_empty() {
        return answer(&style::help_text(&listing(reference())));
    }
    // For tests (mage_ai/tests/cli/test_rust_cli_triggers.py): next runs of schedules read
    // as JSON from stdin, so the port is compared with Python's over a matrix.
    if text_args[0] == "__next-runs" {
        return next_runs();
    }
    // For tests: the top-level commands answered natively, which mage_ai/cli/launch.py
    // sends here (NATIVE there).
    if text_args[0] == "__native" {
        return answer(&format!("{}\n", NATIVE_TOP.join("\n")));
    }
    if text_args[0] == "--cli-version" {
        return answer(&format!("mage-cli {}\n", env!("CARGO_PKG_VERSION")));
    }
    let before_separator: Vec<&String> = text_args.iter().take_while(|a| *a != "--").collect();
    let words = leading_words(&text_args);
    // `mage <command> --help`: the reference, as `mage help <command>` prints it.
    if before_separator.iter().any(|a| *a == "--help") {
        let reference = reference();
        if let Some((command, _)) = reference.longest_command(&words) {
            return answer(&style::help_text(&text(command)));
        }
        if reference.is_group(&words) {
            return answer(&style::help_text(&group_listing(
                reference,
                &words.join(" "),
            )));
        }
        if words.is_empty() {
            return answer(&style::help_text(&listing(reference)));
        }
    }
    if let Some(code) = unknown_subcommand(&words) {
        return code;
    }
    if NATIVE.contains(&text_args[0].as_str()) {
        let rest: Vec<&str> = text_args[1..].iter().map(String::as_str).collect();
        return help(&rest);
    }
    if std::env::var("MAGE_CLI_NATIVE").as_deref() != Ok("0")
        && let Some((command, used)) = reference().longest_command(&words)
        && NATIVE_TOP.contains(&command.path.split(' ').next().unwrap_or_default())
        && let Some(result) = {
            style::set_command(&command.path);
            native(&command.path, &text_args[used..])
        }
    {
        match result {
            Ok(out) => {
                let code = answer(&out);
                style::flush_hints();
                return code;
            }
            Err(Outcome::Exit(code)) => return code,
            Err(Outcome::Python(why)) => {
                if std::env::var("MAGE_CLI_DEBUG").is_ok_and(|v| !v.is_empty() && v != "0") {
                    eprintln!("mage-cli: {} goes to the Python CLI: {why}", command.path);
                }
            }
        }
    }
    python::hand_over(args)
}

fn next_runs() -> i32 {
    use std::io::Read;
    let mut input = String::new();
    if std::io::stdin().read_to_string(&mut input).is_err() {
        return 2;
    }
    let Ok(cases) = serde_json::from_str::<Vec<serde_json::Value>>(&input) else {
        eprintln!("__next-runs reads a JSON list of {{interval, start_time, landing, now}}");
        return 2;
    };
    let answers: Vec<serde_json::Value> = cases
        .iter()
        .map(|case| {
            let time = |key: &str| case[key].as_str().and_then(db::parse_time);
            let Some(now) = time("now") else {
                return serde_json::Value::String("no now".into());
            };
            let schedule = schedule::Schedule {
                interval: case["interval"].as_str().unwrap_or_default().to_string(),
                start_time: time("start_time"),
                landing_time: case["landing"].as_bool().unwrap_or(false),
                is_time: true,
            };
            match schedule.next_execution_date(now) {
                Ok(Some(next)) => next.format("%Y-%m-%dT%H:%M:%SZ").to_string().into(),
                Ok(None) => serde_json::Value::Null,
                Err(_) => "unsupported".into(),
            }
        })
        .collect();
    answer(&(serde_json::Value::Array(answers).to_string() + "\n"))
}

fn main() -> ExitCode {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let code = run(&args);
    ExitCode::from(u8::try_from(code).unwrap_or(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_launchers_list_is_the_native_commands() {
        let mut first: Vec<&str> = COMMANDS
            .iter()
            .filter_map(|c| c.path.split(' ').next())
            .chain(["help"])
            .collect();
        first.sort_unstable();
        first.dedup();
        let mut top = NATIVE_TOP.to_vec();
        top.sort_unstable();
        assert_eq!(first, top);
    }

    #[test]
    fn leading_words_stop_at_the_first_option() {
        let args: Vec<String> = ["workers", "list", "--json", "x"]
            .iter()
            .map(std::string::ToString::to_string)
            .collect();
        assert_eq!(leading_words(&args), ["workers", "list"]);
    }
}
