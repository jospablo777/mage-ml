//! The `mage health` dashboard in the terminal (ratatui), with the engine console's colors
//! (crates/console/src/ui/theme.rs). It reads the database again every 5 seconds; q, Esc or
//! Ctrl-C quits, r reads at once. The terminal is restored on every exit, a panic included.
//! NO_COLOR turns the colors off.

use std::error::Error;
use std::io;
use std::time::Instant;

use chrono::Utc;
use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Bar, BarChart, BarGroup, Block, Borders, Paragraph, Row, Table, Wrap};

use crate::db::Connection;
use crate::health::{self, Health};
use crate::project::Project;
use crate::runs::duration;

#[derive(Clone, Copy)]
struct Palette {
    border: Color,
    text: Color,
    muted: Color,
    purple: Color,
    green: Color,
    warning: Color,
    error: Color,
    color: bool,
}

const DARK: Palette = Palette {
    border: Color::Rgb(68, 68, 79),
    text: Color::Rgb(249, 250, 252),
    muted: Color::Rgb(180, 184, 192),
    purple: Color::Rgb(149, 111, 255),
    green: Color::Rgb(47, 203, 82),
    warning: Color::Rgb(255, 204, 25),
    error: Color::Rgb(255, 84, 125),
    color: true,
};

const LIGHT: Palette = Palette {
    border: Color::Rgb(201, 205, 212),
    text: Color::Rgb(22, 24, 29),
    muted: Color::Rgb(91, 98, 112),
    purple: Color::Rgb(107, 80, 215),
    green: Color::Rgb(0, 138, 21),
    warning: Color::Rgb(160, 110, 0),
    error: Color::Rgb(204, 0, 54),
    color: true,
};

impl Palette {
    fn fg(&self, color: Color) -> Style {
        if self.color {
            Style::default().fg(color)
        } else {
            Style::default()
        }
    }

    fn status(&self, status: &str) -> Style {
        match status {
            "completed" | "healthy" => self.fg(self.green),
            "failed" | "failing" => self.fg(self.error),
            "running" | "degraded" => self.fg(self.warning),
            _ => self.fg(self.muted),
        }
    }

    fn panel<'a>(&self, title: &'a str) -> Block<'a> {
        Block::default()
            .borders(Borders::ALL)
            .border_style(self.fg(self.border))
            .title(Span::styled(
                format!(" {title} "),
                self.fg(self.purple).add_modifier(Modifier::BOLD),
            ))
    }
}

struct Guard;

impl Drop for Guard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), LeaveAlternateScreen);
    }
}

pub fn run(
    connection: &mut Connection,
    project: &Project,
    pipeline: &str,
    light: bool,
) -> Result<(), Box<dyn Error>> {
    let mut palette = if light { LIGHT } else { DARK };
    palette.color = std::env::var_os("NO_COLOR").is_none_or(|v| v.is_empty());
    let mut state = load(connection, project, pipeline);
    let previous_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), LeaveAlternateScreen);
        previous_hook(info);
    }));
    enable_raw_mode()?;
    let _guard = Guard;
    execute!(io::stdout(), EnterAlternateScreen)?;
    let mut terminal = Terminal::new(CrosstermBackend::new(io::stdout()))?;
    let mut read_at = Instant::now();
    loop {
        terminal.draw(|frame| draw(frame, &state, palette, read_at))?;
        if event::poll(std::time::Duration::from_millis(250))? {
            match event::read()? {
                Event::Key(key) if key.kind == KeyEventKind::Press => match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => return Ok(()),
                    KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                        return Ok(());
                    }
                    KeyCode::Char('r') => {
                        state = load(connection, project, pipeline);
                        read_at = Instant::now();
                    }
                    _ => {}
                },
                _ => {}
            }
        }
        if read_at.elapsed() >= health::refresh_every() {
            state = load(connection, project, pipeline);
            read_at = Instant::now();
        }
    }
}

type State = Result<Health, String>;

fn load(connection: &mut Connection, project: &Project, pipeline: &str) -> State {
    health::collect(connection, project, pipeline, Utc::now())
        .map_err(|_| "The database could not be read; r tries again.".to_string())
}

fn draw(frame: &mut ratatui::Frame, state: &State, palette: Palette, read_at: Instant) {
    let area = frame.area();
    if area.width < 60 || area.height < 20 {
        frame.render_widget(
            Paragraph::new("Make the terminal at least 60 x 20 to see the dashboard (q quits).")
                .wrap(Wrap { trim: true }),
            area,
        );
        return;
    }
    let health = match state {
        Ok(health) => health,
        Err(message) => {
            frame.render_widget(
                Paragraph::new(message.as_str()).block(palette.panel("mage health")),
                area,
            );
            return;
        }
    };
    let blocks_height = (health.failing_blocks.len() as u16 + 3).clamp(4, 9);
    let triggers_height = (health.triggers.len() as u16 + 3).clamp(4, 9);
    let rows = Layout::vertical([
        Constraint::Length(3 + health.reasons.len().min(3) as u16),
        Constraint::Length(7),
        Constraint::Min(5),
        Constraint::Length(blocks_height),
        Constraint::Length(triggers_height),
    ])
    .split(area);
    header(frame, rows[0], health, palette, read_at);
    runs_panel(frame, rows[1], health, palette);
    durations(frame, rows[2], health, palette);
    failing(frame, rows[3], health, palette);
    triggers(frame, rows[4], health, palette);
}

fn header(frame: &mut ratatui::Frame, area: Rect, health: &Health, p: Palette, read_at: Instant) {
    let state = health.state.replace('_', " ").to_uppercase();
    let mut lines = vec![Line::from(vec![
        Span::styled(
            health.pipeline.clone(),
            p.fg(p.text).add_modifier(Modifier::BOLD),
        ),
        Span::raw("  "),
        Span::styled(
            format!("● {state}"),
            p.status(&health.state).add_modifier(Modifier::BOLD),
        ),
        Span::styled(format!("   {} ", spinner(read_at)), p.fg(p.purple)),
        Span::styled(refresh_bar(read_at), p.fg(p.purple)),
        Span::styled(
            format!(
                " read {}  ·  r refresh  ·  q quit",
                health::elapsed_text(read_at)
            ),
            p.fg(p.muted),
        ),
    ])];
    for reason in health.reasons.iter().take(3) {
        lines.push(Line::from(Span::styled(reason.clone(), p.fg(p.muted))));
    }
    frame.render_widget(Paragraph::new(lines).block(p.panel("mage health")), area);
}

/// A spinner that turns while the dashboard is live (each frame is 250 ms).
fn spinner(read_at: Instant) -> char {
    const FRAMES: [char; 10] = ['⠋', '⠙', '⠹', '⠸', '⠼', '⠴', '⠦', '⠧', '⠇', '⠏'];
    FRAMES[(read_at.elapsed().as_millis() / 250) as usize % FRAMES.len()]
}

/// Time left until the next read, as a bar that empties.
fn refresh_bar(read_at: Instant) -> String {
    let every = health::refresh_every().as_secs_f64();
    let left = (every - read_at.elapsed().as_secs_f64()).max(0.0) / every;
    crate::style::share_bar(left, 10)
}

fn percent(value: Option<f64>) -> String {
    value.map_or("-".into(), |v| format!("{:.0}%", v * 100.0))
}

fn dash(text: String) -> String {
    if text.is_empty() { "-".into() } else { text }
}

fn runs_panel(frame: &mut ratatui::Frame, area: Rect, health: &Health, p: Palette) {
    let runs = &health.runs;
    let width = area.width.saturating_sub(4) as usize / 2;
    let strip: Vec<Span> = runs
        .last
        .iter()
        .take(width.max(1))
        .rev()
        .map(|run| Span::styled("■ ", p.status(&run.status)))
        .collect();
    let lines = vec![
        Line::from(if strip.is_empty() {
            vec![Span::styled("No runs in 30 days.", p.fg(p.muted))]
        } else {
            strip
        }),
        Line::from(vec![
            Span::styled("■ completed ", p.status("completed")),
            Span::styled("■ failed ", p.status("failed")),
            Span::styled("■ running ", p.status("running")),
            Span::styled("■ other", p.fg(p.muted)),
            Span::styled("   oldest to newest", p.fg(p.muted)),
        ]),
        Line::from(vec![
            Span::styled("30 days ", p.fg(p.muted)),
            Span::styled(
                format!(
                    "{} runs, {} completed, {} failed, {} cancelled, {} running now",
                    runs.total_30d,
                    runs.completed_30d,
                    runs.failed_30d,
                    runs.cancelled_30d,
                    runs.running
                ),
                p.fg(p.text),
            ),
        ]),
        Line::from(vec![
            Span::styled("Success ", p.fg(p.muted)),
            Span::styled(
                format!(
                    "{} (7 days)  {} (30 days)",
                    percent(runs.success_rate_7d),
                    percent(runs.success_rate_30d)
                ),
                p.fg(p.text),
            ),
            Span::styled("   Duration ", p.fg(p.muted)),
            Span::styled(
                format!(
                    "p50 {}  p95 {}",
                    dash(duration(runs.p50_seconds)),
                    dash(duration(runs.p95_seconds))
                ),
                p.fg(p.text),
            ),
            Span::styled("   Last success ", p.fg(p.muted)),
            Span::styled(
                runs.last_success.clone().unwrap_or_else(|| "none".into()),
                p.fg(p.text),
            ),
        ]),
    ];
    frame.render_widget(Paragraph::new(lines).block(p.panel("Runs")), area);
}

fn durations(frame: &mut ratatui::Frame, area: Rect, health: &Health, p: Palette) {
    let runs: Vec<_> = health.runs.last.iter().rev().collect();
    let longest = runs
        .iter()
        .filter_map(|r| r.duration_seconds)
        .max()
        .unwrap_or(0)
        .max(0);
    let title = format!(
        "Duration of each run, oldest to newest, by status (longest {})",
        dash(duration(Some(longest)))
    );
    let inner = area.width.saturating_sub(2);
    if runs.is_empty() {
        frame.render_widget(
            Paragraph::new(Span::styled("No runs in 30 days.", p.fg(p.muted)))
                .block(p.panel(&title)),
            area,
        );
        return;
    }
    // As wide as the panel allows, one gap between bars.
    let count = runs.len() as u16;
    let width = (inner / count).saturating_sub(1).clamp(1, 6);
    let bars: Vec<Bar> = runs
        .iter()
        .map(|run| {
            Bar::default()
                .value(run.duration_seconds.unwrap_or(0).max(0) as u64)
                .text_value(String::new())
                .style(p.status(&run.status))
        })
        .collect();
    frame.render_widget(
        BarChart::default()
            .block(p.panel(&title))
            .data(BarGroup::default().bars(&bars))
            .bar_width(width)
            .bar_gap(1)
            .max(longest.max(1) as u64),
        area,
    );
}

fn failing(frame: &mut ratatui::Frame, area: Rect, health: &Health, p: Palette) {
    if health.failing_blocks.is_empty() {
        frame.render_widget(
            Paragraph::new(Span::styled("No block failed in 30 days.", p.fg(p.muted)))
                .block(p.panel("Failing blocks")),
            area,
        );
        return;
    }
    let rows = health.failing_blocks.iter().map(|b| {
        Row::new(vec![
            b.block.clone(),
            b.failures_30d.to_string(),
            b.last_failed_at
                .clone()
                .unwrap_or_default()
                .replace('T', " ")
                .replace('Z', ""),
            b.last_error.clone().unwrap_or_default(),
        ])
        .style(p.fg(p.text))
    });
    frame.render_widget(
        Table::new(
            rows,
            [
                Constraint::Percentage(22),
                Constraint::Length(9),
                Constraint::Length(20),
                Constraint::Fill(1),
            ],
        )
        .header(
            Row::new(vec!["BLOCK", "FAILURES", "LAST FAILED", "LAST ERROR"]).style(p.fg(p.muted)),
        )
        .block(p.panel("Failing blocks (30 days)")),
        area,
    );
}

fn triggers(frame: &mut ratatui::Frame, area: Rect, health: &Health, p: Palette) {
    if health.triggers.is_empty() {
        frame.render_widget(
            Paragraph::new(Span::styled("No triggers.", p.fg(p.muted))).block(p.panel("Triggers")),
            area,
        );
        return;
    }
    let rows = health.triggers.iter().map(|t| {
        Row::new(vec![
            Span::raw(t.name.clone().unwrap_or_default()),
            Span::raw(t.kind.clone()),
            Span::raw(t.schedule.clone().unwrap_or_else(|| "-".into())),
            Span::styled(
                t.status.clone(),
                if t.status == "active" {
                    p.fg(p.green)
                } else {
                    p.fg(p.muted)
                },
            ),
            Span::raw(
                t.next_run
                    .clone()
                    .unwrap_or_default()
                    .replace('T', " ")
                    .replace('Z', ""),
            ),
            Span::styled(
                t.last_run
                    .as_ref()
                    .map(|l| format!("{} (run {})", l.status, l.id))
                    .unwrap_or_default(),
                t.last_run
                    .as_ref()
                    .map_or(p.fg(p.muted), |l| p.status(&l.status)),
            ),
        ])
    });
    frame.render_widget(
        Table::new(
            rows,
            [
                Constraint::Percentage(24),
                Constraint::Length(9),
                Constraint::Length(14),
                Constraint::Length(9),
                Constraint::Length(20),
                Constraint::Fill(1),
            ],
        )
        .header(
            Row::new(vec![
                "NAME", "TYPE", "SCHEDULE", "STATUS", "NEXT RUN", "LAST RUN",
            ])
            .style(p.fg(p.muted)),
        )
        .block(p.panel("Triggers")),
        area,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::health::{FailingBlock, RecentRun, RunStats};
    use ratatui::backend::TestBackend;

    fn sample() -> Health {
        Health {
            pipeline: "daily_sales".into(),
            state: "failing".into(),
            reasons: vec!["The newest finished run (12) failed.".into()],
            generated_at: "2026-12-08T05:00:00Z".into(),
            runs: RunStats {
                total_30d: 3,
                completed_30d: 2,
                failed_30d: 1,
                last: vec![
                    RecentRun {
                        id: 12,
                        status: "failed".into(),
                        execution_date: None,
                        duration_seconds: Some(5),
                    },
                    RecentRun {
                        id: 11,
                        status: "completed".into(),
                        execution_date: None,
                        duration_seconds: Some(65),
                    },
                ],
                ..Default::default()
            },
            failing_blocks: vec![FailingBlock {
                block: "load_sales".into(),
                failures_30d: 1,
                last_failed_at: Some("2026-12-08T04:59:00Z".into()),
                run_id: 12,
                last_error: Some("KeyError: 'store'".into()),
            }],
            triggers: Vec::new(),
        }
    }

    fn screen(width: u16, height: u16) -> String {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        let state: State = Ok(sample());
        terminal
            .draw(|frame| draw(frame, &state, DARK, Instant::now()))
            .unwrap();
        let buffer = terminal.backend().buffer().clone();
        (0..height)
            .map(|y| {
                (0..width)
                    .map(|x| buffer[(x, y)].symbol().to_string())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn the_dashboard_shows_the_state_runs_and_failures() {
        let text = screen(100, 32);
        for expected in [
            "daily_sales",
            "FAILING",
            "The newest finished run (12) failed.",
            "2 completed, 1 failed",
            "load_sales",
            "KeyError: 'store'",
            "No triggers.",
        ] {
            assert!(text.contains(expected), "{expected} missing:\n{text}");
        }
    }

    #[test]
    fn a_small_terminal_says_so() {
        assert!(screen(50, 10).contains("at least 60 x 20"));
    }
}
