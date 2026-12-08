//! The Python CLI behind the front end: commands that run Python (blocks, pipelines,
//! contracts, `MLflow`, Spark, apps) go to it with their arguments unchanged.

use std::ffi::OsString;
use std::path::PathBuf;
use std::process::Command;

/// Set for the Python CLI, so its launcher never hands the command back to this binary.
pub const BACK_FROM_RUST: &str = "MAGE_CLI";
/// The interpreter the `mage` launcher runs in (`mage_ai/cli/launch.py` sets it).
pub const PYTHON_ENV: &str = "MAGE_CLI_PYTHON";

/// The interpreter: the launcher's, else the one beside this binary (a virtual
/// environment's bin folder), else python3 on PATH.
pub fn interpreter() -> PathBuf {
    if let Some(path) = std::env::var_os(PYTHON_ENV).filter(|p| !p.is_empty()) {
        return PathBuf::from(path);
    }
    if let Ok(exe) = std::env::current_exe()
        && let Some(folder) = exe.parent()
    {
        for name in ["python", "python3"] {
            let candidate = folder.join(name);
            if candidate.is_file() {
                return candidate;
            }
        }
    }
    PathBuf::from("python3")
}

pub fn command(args: &[OsString]) -> Command {
    let mut command = Command::new(interpreter());
    command
        .arg("-m")
        .arg("mage_ai.cli.python_cli")
        .args(args)
        .env(BACK_FROM_RUST, "python");
    command
}

/// Runs the Python CLI in this process's place: its output, signals and exit code are the
/// command's own. Returns only when it could not start.
pub fn hand_over(args: &[OsString]) -> i32 {
    let mut command = command(args);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let error = command.exec();
        eprintln!(
            "mage: could not start Python ({}): {error}. Set {PYTHON_ENV} to the interpreter MageML is installed in.",
            interpreter().display()
        );
        127
    }
    #[cfg(not(unix))]
    {
        match command.status() {
            Ok(status) => status.code().unwrap_or(1),
            Err(error) => {
                eprintln!(
                    "mage: could not start Python ({}): {error}. Set {PYTHON_ENV} to the interpreter MageML is installed in.",
                    interpreter().display()
                );
                127
            }
        }
    }
}
