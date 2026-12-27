//! Progress of a long step, such as a download. `mage run` draws it as a bar in a terminal;
//! a log gets a line for every 10 %.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Starts a line that `mage run` reads as progress: the label, the units done and the total,
/// separated by tabs.
pub const PROGRESS_MARKER: &str = "\u{1e}mage-progress ";
/// Set by `mage run`, which draws the marked lines.
pub const PROGRESS_ENV: &str = "MAGE_PROGRESS";

const REDRAW: Duration = Duration::from_millis(100);
/// How often a log hears of a step whose total is unknown.
const UNKNOWN_TOTAL: Duration = Duration::from_secs(10);

struct Shown {
    at: Instant,
    tenth: u64,
}

static SHOWN: Mutex<Option<HashMap<String, Shown>>> = Mutex::new(None);

/// Reports that `done` of `total` units of a step are done: rows, files or bytes. Call it as
/// often as you like, from any thread; it prints when there is something new to show. A
/// `total` of 0 is unknown.
///
/// ```ignore
/// for (index, url) in urls.iter().enumerate() {
///     download(url)?;
///     mage::progress("Downloading", index as u64 + 1, urls.len() as u64);
/// }
/// ```
pub fn progress(label: &str, done: u64, total: u64) {
    let marked = std::env::var_os(PROGRESS_ENV).is_some();
    if let Some(line) = next_line(label, done, total, marked, Instant::now()) {
        println!("{line}");
    }
}

fn next_line(label: &str, done: u64, total: u64, marked: bool, now: Instant) -> Option<String> {
    let mut shown = SHOWN.lock().ok()?;
    let shown = shown.get_or_insert_with(HashMap::new);
    let done = if total > 0 { done.min(total) } else { done };
    let finished = total > 0 && done == total;
    // Wide enough for any count of bytes times ten.
    let tenth = (u128::from(done) * 10)
        .checked_div(u128::from(total))
        .and_then(|tenth| u64::try_from(tenth).ok())
        .unwrap_or(0);
    let due = shown.get(label).is_none_or(|last| {
        let waited = now.duration_since(last.at);
        if marked {
            waited >= REDRAW
        } else if total == 0 {
            waited >= UNKNOWN_TOTAL
        } else {
            tenth > last.tenth
        }
    });
    if !(due || finished) {
        return None;
    }
    if finished {
        // The next step with this label starts over.
        shown.remove(label);
    } else {
        shown.insert(label.to_string(), Shown { at: now, tenth });
    }
    let label = label.replace(['\t', '\n', '\r'], " ");
    Some(if marked {
        format!("{PROGRESS_MARKER}{label}\t{done}\t{total}")
    } else if total == 0 {
        format!("{label}: {done}")
    } else {
        format!("{label}: {} % ({done} of {total})", tenth * 10)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_log_gets_a_line_for_each_tenth() {
        let now = Instant::now();
        let lines: Vec<String> = (1..=1000)
            .filter_map(|done| next_line("log", done, 1000, false, now))
            .collect();
        assert_eq!(lines.len(), 11, "{lines:?}");
        assert_eq!(lines[1], "log: 10 % (100 of 1000)");
        assert_eq!(lines[10], "log: 100 % (1000 of 1000)");
    }

    #[test]
    fn a_terminal_gets_ten_lines_a_second_and_the_last_one() {
        let start = Instant::now();
        let at = |done: u64| start + Duration::from_millis(done);
        let lines: Vec<String> = (1..=1000)
            .filter_map(|done| next_line("bar", done, 1000, true, at(done)))
            .collect();
        assert_eq!(lines.len(), 11, "{lines:?}");
        assert_eq!(lines[10], format!("{PROGRESS_MARKER}bar\t1000\t1000"));
    }

    #[test]
    fn an_unknown_total_and_a_huge_one_are_fine() {
        let now = Instant::now();
        assert_eq!(
            next_line("rows", 5, 0, false, now).as_deref(),
            Some("rows: 5")
        );
        assert_eq!(next_line("rows", 6, 0, false, now), None);
        assert_eq!(
            next_line("big", u64::MAX / 2, u64::MAX, false, now).as_deref(),
            Some("big: 40 % (9223372036854775807 of 18446744073709551615)")
        );
    }
}
