//! Terminal styling: colors and bold only when stdout is a terminal, `NO_COLOR` is unset and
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
    status_as(text, text.split_whitespace().next().unwrap_or(""))
}

/// Any text in the color of a status.
pub fn status_as(text: &str, word: &str) -> String {
    let code = match word {
        "completed" | "active" | "healthy" | "HEALTHY" => "92",
        "failed" | "upstream_failed" | "failing" | "FAILING" | "ERROR" | "CRITICAL" => "91",
        "running" | "queued" | "degraded" | "DEGRADED" | "WARNING" => "93",
        "cancelled" | "inactive" | "initial" | "condition_failed" => "2",
        _ => return text.to_string(),
    };
    paint(text, code)
}

static HINTS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// A hint after a command's output, on stderr and only on a terminal. Kept until the output
/// is written (`flush_hints`), so it comes after it.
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

/// Where the CLI reference reads on GitHub (docs-md, written from docs/cli).
pub const DOCS: &str = "https://github.com/jospablo777/mage-ml/blob/main/docs-md/cli";

static COMMAND: OnceLock<String> = OnceLock::new();

/// The native command running, for the docs link of its errors.
pub fn set_command(path: &str) {
    let _ = COMMAND.set(path.to_string());
}

fn stderr_color() -> bool {
    std::io::stderr().is_terminal()
        && std::env::var_os("NO_COLOR").is_none_or(|v| v.is_empty())
        && std::env::var("TERM").map_or(true, |t| t != "dumb")
}

fn paint_err(text: &str, code: &str) -> String {
    if stderr_color() {
        format!("\x1b[{code}m{text}\x1b[0m")
    } else {
        text.to_string()
    }
}

/// The docs of a command or group: its section of the CLI reference on GitHub.
pub fn docs_line(path: &str) -> Option<String> {
    let reference = crate::reference::reference();
    if let Some(command) = reference.find(path) {
        let page = command.page.as_deref()?;
        let anchor = format!("mage {path}").replace(' ', "-");
        return Some(format!("{DOCS}/{page}.md#{anchor}"));
    }
    // A group (`triggers`): the page of its commands, at the first of them.
    let prefix = format!("{path} ");
    let first = reference
        .commands
        .iter()
        .find(|c| !path.is_empty() && c.path.starts_with(&prefix))?;
    let page = first.page.as_deref()?;
    let anchor = format!("mage {}", first.path).replace(' ', "-");
    Some(format!("{DOCS}/{page}.md#{anchor}"))
}

/// Names close to a mistyped one: those that contain it or that it contains first, then
/// those a small edit away; at most five.
pub fn close_names<'a>(wanted: &str, names: &'a [String]) -> Vec<&'a str> {
    let wanted_lower = wanted.to_lowercase();
    let mut scored: Vec<(usize, &str)> = names
        .iter()
        .filter_map(|name| {
            let lower = name.to_lowercase();
            let score = if lower.contains(&wanted_lower) || wanted_lower.contains(&lower) {
                0
            } else {
                edit_distance(&lower, &wanted_lower)
            };
            (score <= 2.max(wanted.chars().count() / 3)).then_some((score, name.as_str()))
        })
        .collect();
    scored.sort_unstable();
    scored.dedup_by(|a, b| a.1 == b.1);
    scored.into_iter().take(5).map(|(_, n)| n).collect()
}

fn edit_distance(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.chars().enumerate() {
        let mut previous = row[0];
        row[0] = i + 1;
        for (j, cb) in b.iter().enumerate() {
            let current = row[j + 1];
            row[j + 1] = (row[j + 1] + 1)
                .min(row[j] + 1)
                .min(previous + usize::from(ca != *cb));
            previous = current;
        }
    }
    row[b.len()]
}

/// `text` padded with spaces to `width` characters (not bytes); longer text is kept whole.
pub fn pad(text: &str, width: usize) -> String {
    format!("{text:<width$}")
}

/// `key: value` lines, the values lined up at `width`, as the Python CLI writes them.
pub fn key_values<K: AsRef<str>, V: std::fmt::Display>(pairs: &[(K, V)], width: usize) -> String {
    use std::fmt::Write as _;
    pairs.iter().fold(String::new(), |mut out, (key, value)| {
        let key = format!("{}:", key.as_ref());
        let _ = writeln!(out, "{} {value}", label(&pad(&key, width)));
        out
    })
}

/// Labels of `key: value` lines, dim on a terminal so the values stand out.
pub fn label(text: &str) -> String {
    dim(text)
}

/// An error: what went wrong, on its own line, then the command's docs.
/// `✖ mage triggers show: No trigger nightly. mage triggers list shows them.`
pub fn error(message: &str) {
    let command = COMMAND.get().cloned().unwrap_or_default();
    let label = if command.is_empty() {
        "error".to_string()
    } else {
        format!("mage {command}")
    };
    eprintln!("{} {}", paint_err(&format!("✖ {label}:"), "1;91"), message);
    if let Some(docs) = docs_line(&command) {
        eprintln!("  {} mage help {command}", paint_err("→ help:", "2"));
        eprintln!(
            "  {} {}",
            paint_err("→ docs:", "2"),
            paint_err(&docs, "2;4")
        );
    }
}

/// A warning: the command goes on.
#[allow(dead_code)]
pub fn warning(message: &str) {
    eprintln!("{} {}", paint_err("▲ warning:", "1;93"), message);
}

/// A count of terminal cells from a fractional width, rounded by `round`;
/// negative and NaN widths are zero cells.
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a terminal width, clamped to zero and far below usize::MAX"
)]
fn cells(width: f64, round: fn(f64) -> f64) -> usize {
    round(width).max(0.0) as usize
}

/// A bar of `width` cells for a share from 0 to 1: `████████░░`.
pub fn share_bar(share: f64, width: usize) -> String {
    let filled = cells(share.clamp(0.0, 1.0) * width as f64, f64::round).min(width);
    format!("{}{}", "█".repeat(filled), "░".repeat(width - filled))
}

/// The cells of a block's time within its run: `··███····`.
pub fn timeline(start: f64, length: f64, total: f64, width: usize) -> String {
    if total <= 0.0 {
        return "·".repeat(width);
    }
    let from = cells(start / total * width as f64, f64::floor).min(width.saturating_sub(1));
    let span = cells(length / total * width as f64, f64::ceil).max(1);
    let to = (from + span).min(width);
    format!(
        "{}{}{}",
        "·".repeat(from),
        "█".repeat(to - from),
        "·".repeat(width - to)
    )
}

/// `mage help` on a terminal: titles bold, command names and example commands in color.
/// The text is the Python CLI's; only escapes are added, line by line.
pub fn help_text(text: &str) -> String {
    if !color() {
        return text.to_string();
    }
    let mut out = String::new();
    for line in text.split_inclusive('\n') {
        let body = line.trim_end_matches('\n');
        let newline = &line[body.len()..];
        let styled = if body.starts_with("mage ") && !body.contains("  ") {
            paint(body, "1;95")
        } else if let Some(rest) = body.strip_prefix("Usage: ") {
            format!("{} {}", paint("Usage:", "1"), paint(rest, "96"))
        } else if matches!(body, "Arguments:" | "Options:") || body.starts_with("Example: ") {
            paint(body, "1")
        } else if let Some(command) = body.strip_prefix("  $ ") {
            format!("  {} {}", paint("$", "2"), paint(command, "96"))
        } else if body.starts_with("  ") && !body.starts_with("   ") {
            // A listed command or a parameter: its name in color, the rest as it is.
            let inner = &body[2..];
            match inner.find("  ") {
                Some(end) if end > 0 => {
                    format!("  {}{}", paint(&inner[..end], "96"), &inner[end..])
                }
                _ => body.to_string(),
            }
        } else if !body.is_empty()
            && !body.starts_with(' ')
            && !body.contains("  ")
            && body.len() < 40
            && !body.ends_with('.')
        {
            // A group title of the listing.
            paint(body, "1")
        } else {
            body.to_string()
        };
        out.push_str(&styled);
        out.push_str(newline);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bars() {
        assert_eq!(share_bar(0.8, 10), "████████░░");
        assert_eq!(share_bar(1.5, 4), "████");
        assert_eq!(timeline(0.0, 5.0, 10.0, 10), "█████·····");
        assert_eq!(timeline(5.0, 0.0, 10.0, 10), "·····█····");
        assert_eq!(timeline(9.9, 5.0, 10.0, 10), "·········█");
        assert_eq!(timeline(0.0, 1.0, 0.0, 3), "···");
    }

    #[test]
    fn docs_lines_name_the_section() {
        let line = docs_line("triggers list").unwrap();
        assert!(
            line.ends_with("projects-and-runs.md#mage-triggers-list"),
            "{line}"
        );
        assert!(docs_line("nosuch").is_none());
    }

    #[test]
    fn close_names_for_a_typo() {
        let names: Vec<String> = ["nightly", "hourly_sync", "daily_sales", "weekly"]
            .iter()
            .map(std::string::ToString::to_string)
            .collect();
        assert_eq!(close_names("nighty", &names), ["nightly"]);
        assert_eq!(close_names("daily", &names), ["daily_sales"]);
        assert_eq!(close_names("zzzzzz", &names), Vec::<&str>::new());
    }
}
