//! Terminal styling: colors and bold only when stdout is a terminal, NO_COLOR is unset and
//! TERM is not dumb. Pipes and files get plain text, byte for byte the Python CLI's (the
//! parity tests read through pipes). Hints go to stderr, on a terminal only.

use std::io::IsTerminal;
use std::sync::OnceLock;

static COLOR: OnceLock<bool> = OnceLock::new();

pub fn color() -> bool {
    *COLOR.get_or_init(|| {
        std::io::stdout().is_terminal()
            && std::env::var_os("NO_COLOR").is_none_or(|v| v.is_empty())
            && std::env::var("TERM").map_or(true, |t| t != "dumb")
    })
}

fn paint(text: &str, code: &str) -> String {
    if color() && !text.trim().is_empty() {
        format!("\x1b[{code}m{text}\x1b[0m")
    } else {
        text.to_string()
    }
}

pub fn bold(text: &str) -> String {
    paint(text, "1")
}

pub fn dim(text: &str) -> String {
    paint(text, "2")
}

/// A status word in its color: green done, red failed, yellow in progress, dim otherwise.
pub fn status(text: &str) -> String {
    let word = text.split_whitespace().next().unwrap_or("");
    let code = match word {
        "completed" | "active" | "healthy" | "HEALTHY" => "32",
        "failed" | "upstream_failed" | "failing" | "FAILING" | "ERROR" | "CRITICAL" => "31",
        "running" | "queued" | "degraded" | "DEGRADED" | "WARNING" => "33",
        "cancelled" | "inactive" | "initial" | "condition_failed" => "2",
        _ => return text.to_string(),
    };
    paint(text, code)
}

static HINTS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// A hint after a command's output, on stderr and only on a terminal. Kept until the output
/// is written (flush_hints), so it comes after it.
pub fn hint(text: &str) {
    if color()
        && let Ok(mut hints) = HINTS.lock()
    {
        hints.push(dim(text));
    }
}

pub fn flush_hints() {
    if let Ok(mut hints) = HINTS.lock() {
        for hint in hints.drain(..) {
            eprintln!("{hint}");
        }
    }
}
