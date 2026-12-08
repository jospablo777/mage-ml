//! `mage`: the MageML command line (CLI_RUST.md). It prints help and runs the commands
//! that read state (triggers, runs, logs, health) itself, without starting Python; every
//! other command goes to the Python CLI with its arguments unchanged.

mod args;
mod completions;
mod db;
mod health;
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
/// The first words of the commands native() answers, with help.
const NATIVE_TOP: &[&str] = &[
    "help",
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
    /// know): the Python CLI answers the whole command. Why, with MAGE_CLI_DEBUG=1.
    Python(String),
    /// It failed; the message is printed to stderr.
    Exit(i32),
}

/// Prints an error, as the Python CLI does (stderr), and ends with its code.
pub fn fail(code: i32, message: &str) -> Outcome {
    style::error(message);
    Outcome::Exit(code)
}

pub fn open_project(given: &str) -> Result<project::Project, Outcome> {
    use project::ProjectError;
    project::Project::open(given).map_err(|error| match error {
        ProjectError::NotFound(path) => fail(4, &format!("No project at {}.", path.display())),
        ProjectError::NeedsPython(why) | ProjectError::Unsupported(why) => Outcome::Python(why),
    })
}

/// A native command: its words after the command's path.
fn native(path: &str, rest: &[String]) -> Option<Result<String, Outcome>> {
    let parsed = |valued: &[&str], flags: &[&str]| args::Args::parse(rest, valued, flags);
    match path {
        "triggers list" => Some(
            parsed(&["--pipeline", "--status", "--type"], &["--json"])
                .map_or(Err(Outcome::Python("an option".into())), |a| {
                    triggers::list(&a)
                }),
        ),
        "triggers show" => Some(
            parsed(&["--pipeline"], &["--json"])
                .map_or(Err(Outcome::Python("an option".into())), |a| {
                    triggers::show(&a)
                }),
        ),
        "runs list" => Some(
            parsed(
                &["--pipeline", "--status", "--trigger", "--limit"],
                &["--json"],
            )
            .map_or(Err(Outcome::Python("an option".into())), |a| runs::list(&a)),
        ),
        "runs show" => Some(
            parsed(&[], &["--json"])
                .map_or(Err(Outcome::Python("an option".into())), |a| runs::show(&a)),
        ),
        "runs wait" => Some(
            parsed(&["--timeout"], &[])
                .map_or(Err(Outcome::Python("an option".into())), |a| runs::wait(&a)),
        ),
        "logs" => Some(
            parsed(
                &["--block", "--level", "--grep", "--tail"],
                &["--follow", "-f", "--json"],
            )
            .map_or(Err(Outcome::Python("an option".into())), |a| runs::logs(&a)),
        ),
        "status" => Some(
            parsed(&["--port"], &["--json"])
                .map_or(Err(Outcome::Python("an option".into())), |a| {
                    system::status(&a)
                }),
        ),
        "doctor" => Some(
            parsed(&[], &["--json"]).map_or(Err(Outcome::Python("an option".into())), |a| {
                system::doctor(&a)
            }),
        ),
        "config" => Some(
            parsed(&[], &["--json"]).map_or(Err(Outcome::Python("an option".into())), |a| {
                system::config(&a)
            }),
        ),
        "completions" => Some(
            parsed(&[], &[]).map_or(Err(Outcome::Python("an option".into())), |a| {
                completions::completions(&a)
            }),
        ),
        "pipelines list" => Some(
            parsed(&[], &["--json"]).map_or(Err(Outcome::Python("an option".into())), |a| {
                pipelines::list(&a)
            }),
        ),
        "pipelines graph" => Some(
            parsed(&[], &["--status", "--json"])
                .map_or(Err(Outcome::Python("an option".into())), |a| {
                    pipelines::graph(&a)
                }),
        ),
        "pipelines validate" => Some(
            parsed(&[], &[]).map_or(Err(Outcome::Python("an option".into())), |a| {
                pipelines::validate(&a)
            }),
        ),
        "tui" => Some(parsed(&[], &["--light"]).map_or(
            Err(Outcome::Python("an option".into())),
            |a| {
                let given = if a.positional_count() == 0 {
                    "."
                } else {
                    a.positional(0)
                };
                let project = open_project(given)?;
                let mut connection =
                    db::connect(&project.database).map_err(|e| fail(1, &format!("{e}")))?;
                if !std::io::IsTerminal::is_terminal(&std::io::stdout()) {
                    return Err(fail(
                        2,
                        "mage tui needs a terminal; mage pipelines list prints the overview.",
                    ));
                }
                tui::run_project(&mut connection, &project, a.flag("--light"))
                    .map_err(|e| fail(1, &format!("{e}")))?;
                Ok(String::new())
            },
        )),
        "health" => Some(
            parsed(&[], &["--once", "--json", "--light"])
                .map_or(Err(Outcome::Python("an option".into())), |a| {
                    health::health(&a)
                }),
        ),
        _ => None,
    }
}

pub fn print(out: &str) -> i32 {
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
        return print(&style::help_text(&listing(reference)));
    }
    let path = words.join(" ");
    if let Some(command) = reference.find(&path) {
        return print(&style::help_text(&text(command)));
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
        return print(&style::help_text(&listing(reference())));
    }
    // For tests (mage_ai/tests/cli/test_rust_cli_triggers.py): next runs of schedules read
    // as JSON from stdin, so the port is compared with Python's over a matrix.
    if text_args[0] == "__next-runs" {
        return next_runs();
    }
    // For tests: the top-level commands answered natively, which mage_ai/cli/launch.py
    // sends here (NATIVE there).
    if text_args[0] == "__native" {
        return print(&format!("{}\n", NATIVE_TOP.join("\n")));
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
            return print(&style::help_text(&text(command)));
        }
        if reference.is_group(&words) {
            return print(&style::help_text(&group_listing(
                reference,
                &words.join(" "),
            )));
        }
        if words.is_empty() {
            return print(&style::help_text(&listing(reference)));
        }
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
                let code = print(&out);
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
    python::hand_over(&args)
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
    print(&(serde_json::Value::Array(answers).to_string() + "\n"))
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
