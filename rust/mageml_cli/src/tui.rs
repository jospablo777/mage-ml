//! The `mage health` dashboard in the terminal (ratatui), with the engine console's colors
//! (crates/console/src/ui/theme.rs). It reads the database again every 5 seconds; q, Esc or
//! Ctrl-C quits, r reads at once. The terminal is restored on every exit, a panic included.
//! `NO_COLOR` turns the colors off.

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
use ratatui::widgets::{
    Bar, BarChart, BarGroup, Block, BorderType, Paragraph, Row as TableRow, Table, Wrap,
};

use crate::db::Connection;
use crate::health::{self, Health};
use crate::project::Project;
use crate::runs::duration;

/// `MageML`'s colors (crates/brand, as the engine console's), or none with `NO_COLOR`.
#[derive(Clone, Copy)]
struct Palette {
    canvas: Color,
    panel: Color,
    border: Color,
    text: Color,
    muted: Color,
    purple: Color,
    lavender: Color,
    accent: Color,
    green: Color,
    warning: Color,
    error: Color,
    selected: Color,
    color: bool,
}

const fn rgb((r, g, b): mage_brand::Rgb) -> Color {
    Color::Rgb(r, g, b)
}

const fn from_brand(p: mage_brand::Palette) -> Palette {
    Palette {
        canvas: rgb(p.canvas),
        panel: rgb(p.panel),
        border: rgb(p.border),
        text: rgb(p.text),
        muted: rgb(p.muted),
        purple: rgb(p.purple),
        lavender: rgb(p.lavender),
        accent: rgb(p.rust_accent),
        green: rgb(p.green),
        warning: rgb(p.warning),
        error: rgb(p.error),
        selected: rgb(p.selected),
        color: true,
    }
}

const DARK: Palette = from_brand(mage_brand::DARK);
const LIGHT: Palette = from_brand(mage_brand::LIGHT);

impl Palette {
    fn fg(&self, color: Color) -> Style {
        if self.color {
            Style::default().fg(color)
        } else {
            Style::default()
        }
    }

    fn strong(&self, color: Color) -> Style {
        self.fg(color).add_modifier(Modifier::BOLD)
    }

    fn status(&self, status: &str) -> Style {
        match status {
            "completed" | "healthy" | "active" => self.fg(self.green),
            "failed" | "failing" => self.fg(self.error),
            "running" | "degraded" => self.fg(self.warning),
            _ => self.fg(self.muted),
        }
    }

    /// The whole screen's background.
    fn canvas(&self) -> Style {
        if self.color {
            Style::default().bg(self.canvas).fg(self.text)
        } else {
            Style::default()
        }
    }

    /// A rounded panel on the panel color, its title muted and bold, as the console's.
    fn panel<'a>(&self, title: &'a str) -> Block<'a> {
        let block = Block::bordered()
            .border_type(BorderType::Rounded)
            .border_style(self.fg(self.border))
            .title(Span::styled(format!(" {title} "), self.strong(self.muted)));
        if self.color {
            block.style(Style::default().bg(self.panel).fg(self.text))
        } else {
            block
        }
    }
}

/// `MageML`'s mark (crates/brand), two pixels per cell.
fn logo(frame: &mut ratatui::Frame, area: Rect, p: Palette) {
    let base = match p.canvas {
        Color::Rgb(r, g, b) => (r, g, b),
        _ => mage_brand::DARK.canvas,
    };
    let pixel = |x: u16, y: u16| {
        mage_brand::logo::pixel(x, y, area.width, area.height * 2, base)
            .map_or(p.canvas, |(r, g, b)| Color::Rgb(r, g, b))
    };
    let lines: Vec<Line> = (0..area.height)
        .map(|y| {
            Line::from(
                (0..area.width)
                    .map(|x| {
                        Span::styled(
                            "▀",
                            Style::default().fg(pixel(x, y * 2)).bg(pixel(x, y * 2 + 1)),
                        )
                    })
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    frame.render_widget(Paragraph::new(lines), area);
}

/// The header of every dashboard: the mark, the wordmark and what this screen is, then
/// its lines (state, reasons, keys).
fn brand_header(
    frame: &mut ratatui::Frame,
    area: Rect,
    p: Palette,
    screen: &str,
    lines: Vec<Line<'static>>,
) {
    frame.render_widget(Block::default().style(p.canvas()), area);
    let text_x = if p.color && area.width >= 60 {
        logo(frame, Rect::new(area.x + 1, area.y + 1, 8, 3), p);
        area.x + 11
    } else {
        area.x + 1
    };
    let mut all = vec![Line::from(vec![
        Span::styled("Mage", p.strong(p.text)),
        Span::styled("ML", p.strong(p.accent)),
        Span::styled(format!("  {screen}"), p.fg(p.lavender)),
    ])];
    all.extend(lines);
    frame.render_widget(
        Paragraph::new(all),
        Rect::new(
            text_x,
            area.y + 1,
            area.width.saturating_sub(text_x - area.x + 1),
            area.height.saturating_sub(1),
        ),
    );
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
    let blocks_height = rows_height(health.failing_blocks.len());
    let triggers_height = rows_height(health.triggers.len());
    frame.render_widget(Block::default().style(palette.canvas()), area);
    let rows = Layout::vertical([
        Constraint::Length(5 + cells(health.reasons.len().min(3))),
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

/// A count as terminal cells, capped at the largest a terminal holds.
fn cells(count: usize) -> u16 {
    u16::try_from(count).unwrap_or(u16::MAX)
}

/// The height of a panel listing `count` rows: border, title and a row each, 4 to 9.
fn rows_height(count: usize) -> u16 {
    cells(count).saturating_add(3).clamp(4, 9)
}

fn header(frame: &mut ratatui::Frame, area: Rect, health: &Health, p: Palette, read_at: Instant) {
    let state = health.state.replace('_', " ").to_uppercase();
    let mut lines = vec![Line::from(vec![
        Span::styled(health.pipeline.clone(), p.strong(p.text)),
        Span::raw("  "),
        Span::styled(
            format!("● {state}"),
            p.status(&health.state).add_modifier(Modifier::BOLD),
        ),
        Span::styled(format!("   {} ", spinner(read_at)), p.fg(p.purple)),
        Span::styled(refresh_bar(read_at), p.fg(p.purple)),
        Span::styled(
            format!(" read {}", health::elapsed_text(read_at)),
            p.fg(p.muted),
        ),
    ])];
    lines.extend(
        health
            .reasons
            .iter()
            .take(3)
            .map(|reason| Line::from(Span::styled(reason.clone(), p.fg(p.muted)))),
    );
    lines.push(Line::from(Span::styled(
        "r refresh  ·  q quit",
        p.fg(p.muted),
    )));
    brand_header(frame, area, p, "health", lines);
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
    let count = cells(runs.len());
    let width = (inner / count).saturating_sub(1).clamp(1, 6);
    let bars: Vec<Bar> = runs
        .iter()
        .map(|run| {
            Bar::default()
                .value(
                    run.duration_seconds
                        .and_then(|s| u64::try_from(s).ok())
                        .unwrap_or(0),
                )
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
            .max(u64::try_from(longest).unwrap_or(0).max(1)),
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
        TableRow::new(vec![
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
            TableRow::new(vec!["BLOCK", "FAILURES", "LAST FAILED", "LAST ERROR"])
                .style(p.fg(p.muted)),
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
        TableRow::new(vec![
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
            TableRow::new(vec![
                "NAME", "TYPE", "SCHEDULE", "STATUS", "NEXT RUN", "LAST RUN",
            ])
            .style(p.fg(p.muted)),
        )
        .block(p.panel("Triggers")),
        area,
    );
}

// ------------------------------------------------------------------------------ mage tui

/// `mage tui [project]`: needs a terminal.
pub fn command(args: &crate::args::Args) -> Result<String, crate::Outcome> {
    use crate::fail;
    let given = if args.positional_count() == 0 {
        "."
    } else {
        args.positional(0)
    };
    let project = crate::open_project(given)?;
    let mut connection =
        crate::db::connect(&project.database).map_err(|e| fail(1, &e.to_string()))?;
    if !io::IsTerminal::is_terminal(&io::stdout()) {
        return Err(fail(
            2,
            "mage tui needs a terminal; mage pipelines list prints the overview.",
        ));
    }
    run_project(&mut connection, &project, args.flag("--light"))
        .map_err(|e| fail(1, &e.to_string()))?;
    Ok(String::new())
}

/// One pipeline in the overview.
struct PipelineRow {
    uuid: String,
    health: Result<Health, String>,
}

enum View {
    List,
    Health(String),
    Graph(String),
}

fn load_all(connection: &mut Connection, project: &Project) -> Vec<PipelineRow> {
    crate::pipelines::uuids(&project.path)
        .into_iter()
        .map(|uuid| PipelineRow {
            health: load(connection, project, &uuid),
            uuid,
        })
        .collect()
}

/// Escapes out: the graph is drawn by ratatui, which colors on its own.
fn strip_ansi(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\x1b' && chars.peek() == Some(&'[') {
            for next in chars.by_ref() {
                if next.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// `mage tui <project>`: every pipeline at a glance (state, last runs, success, p50,
/// triggers); Enter opens its health, g its graph, Esc goes back, r reads again, q quits.
pub fn run_project(
    connection: &mut Connection,
    project: &Project,
    light: bool,
) -> Result<(), Box<dyn Error>> {
    let mut palette = if light { LIGHT } else { DARK };
    palette.color = std::env::var_os("NO_COLOR").is_none_or(|v| v.is_empty());
    let mut rows = load_all(connection, project);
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
    let mut selected = 0usize;
    let mut view = View::List;
    let mut detail: Option<State> = None;
    loop {
        terminal.draw(|frame| match &view {
            View::List => draw_list(frame, project, &rows, selected, palette, read_at),
            View::Health(_) => {
                if let Some(state) = &detail {
                    draw(frame, state, palette, read_at);
                }
            }
            View::Graph(uuid) => draw_graph(frame, project, uuid, palette),
        })?;
        if event::poll(std::time::Duration::from_millis(250))?
            && let Event::Key(key) = event::read()?
            && key.kind == KeyEventKind::Press
        {
            {
                let ctrl_c =
                    key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL);
                if ctrl_c || key.code == KeyCode::Char('q') {
                    return Ok(());
                }
                match (&view, key.code) {
                    (View::List, KeyCode::Down | KeyCode::Char('j')) => {
                        selected = (selected + 1).min(rows.len().saturating_sub(1));
                    }
                    (View::List, KeyCode::Up | KeyCode::Char('k')) => {
                        selected = selected.saturating_sub(1);
                    }
                    (View::List, KeyCode::Enter) => {
                        if let Some(row) = rows.get(selected) {
                            detail = Some(load(connection, project, &row.uuid));
                            view = View::Health(row.uuid.clone());
                        }
                    }
                    (View::List, KeyCode::Char('g')) => {
                        if let Some(row) = rows.get(selected) {
                            view = View::Graph(row.uuid.clone());
                        }
                    }
                    (View::List, KeyCode::Esc) => return Ok(()),
                    (_, KeyCode::Esc | KeyCode::Backspace | KeyCode::Left) => view = View::List,
                    (_, KeyCode::Char('r')) => {
                        rows = load_all(connection, project);
                        if let View::Health(uuid) = &view {
                            detail = Some(load(connection, project, uuid));
                        }
                        read_at = Instant::now();
                    }
                    _ => {}
                }
            }
        }
        if read_at.elapsed() >= health::refresh_every() {
            rows = load_all(connection, project);
            if let View::Health(uuid) = &view {
                detail = Some(load(connection, project, uuid));
            }
            read_at = Instant::now();
        }
    }
}

/// A pipeline of the list: state, last runs, 7-day success, p50 and active triggers.
fn list_row(row: &PipelineRow, selected: bool, p: Palette) -> TableRow<'static> {
    let (state, strip, success, p50, triggers) = match &row.health {
        Ok(h) => (
            h.state.replace('_', " "),
            h.runs
                .last
                .iter()
                .take(12)
                .rev()
                .map(|r| Span::styled("■", p.status(&r.status)))
                .collect::<Vec<_>>(),
            percent(h.runs.success_rate_7d),
            dash(duration(h.runs.p50_seconds)),
            format!(
                "{}/{}",
                h.triggers.iter().filter(|t| t.status == "active").count(),
                h.triggers.len()
            ),
        ),
        Err(error) => (
            error.clone(),
            Vec::new(),
            "-".into(),
            "-".into(),
            "-".into(),
        ),
    };
    let style = match (selected, p.color) {
        (true, true) => Style::default().bg(p.selected).add_modifier(Modifier::BOLD),
        (true, false) => Style::default().add_modifier(Modifier::REVERSED),
        _ => Style::default(),
    };
    let state_word = row
        .health
        .as_ref()
        .map(|h| h.state.clone())
        .unwrap_or_default();
    TableRow::new(vec![
        ratatui::widgets::Cell::from(row.uuid.clone()),
        ratatui::widgets::Cell::from(Span::styled(format!("● {state}"), p.status(&state_word))),
        ratatui::widgets::Cell::from(Line::from(strip)),
        ratatui::widgets::Cell::from(success),
        ratatui::widgets::Cell::from(p50),
        ratatui::widgets::Cell::from(triggers),
    ])
    .style(style)
}

fn draw_list(
    frame: &mut ratatui::Frame,
    project: &Project,
    rows: &[PipelineRow],
    selected: usize,
    p: Palette,
    read_at: Instant,
) {
    let area = frame.area();
    frame.render_widget(Block::default().style(p.canvas()), area);
    let parts = Layout::vertical([Constraint::Length(5), Constraint::Min(3)]).split(area);
    let failing = rows
        .iter()
        .filter(|r| r.health.as_ref().is_ok_and(|h| h.state == "failing"))
        .count();
    let degraded = rows
        .iter()
        .filter(|r| r.health.as_ref().is_ok_and(|h| h.state == "degraded"))
        .count();
    let name = project
        .path
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .to_string();
    brand_header(
        frame,
        parts[0],
        p,
        "pipelines",
        vec![
            Line::from(vec![
                Span::styled(name, p.strong(p.text)),
                Span::styled(format!("  {} pipelines  ", rows.len()), p.fg(p.muted)),
                Span::styled(format!("● {failing} failing  "), p.status("failing")),
                Span::styled(format!("● {degraded} degraded  "), p.status("degraded")),
                Span::styled(format!("{}", spinner(read_at)), p.fg(p.purple)),
            ]),
            Line::from(Span::styled(
                "↑↓ select  ·  Enter health  ·  g graph  ·  r refresh  ·  q quit",
                p.fg(p.muted),
            )),
        ],
    );
    if rows.is_empty() {
        frame.render_widget(
            Paragraph::new("No pipelines in this project yet.").block(p.panel("Pipelines")),
            parts[1],
        );
        return;
    }
    let table_rows = rows
        .iter()
        .enumerate()
        .map(|(index, row)| list_row(row, index == selected, p));
    frame.render_widget(
        Table::new(
            table_rows,
            [
                Constraint::Percentage(30),
                Constraint::Length(12),
                Constraint::Length(14),
                Constraint::Length(9),
                Constraint::Length(9),
                Constraint::Length(9),
            ],
        )
        .header(
            TableRow::new(vec![
                "PIPELINE",
                "STATE",
                "LAST RUNS",
                "SUCCESS",
                "P50",
                "TRIGGERS",
            ])
            .style(p.fg(p.muted)),
        )
        .block(p.panel("Pipelines (7-day success, newest runs at the right)")),
        parts[1],
    );
}

fn draw_graph(frame: &mut ratatui::Frame, project: &Project, uuid: &str, p: Palette) {
    let text = match crate::pipelines::read(&project.path, uuid) {
        Ok(pipeline) => strip_ansi(&crate::pipelines::graph_text(&pipeline, None)),
        Err(error) => error,
    };
    frame.render_widget(
        Paragraph::new(text)
            .block(p.panel("Graph (Esc back)"))
            .style(p.fg(p.text)),
        frame.area(),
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
                command_line: false,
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
    fn the_overview_lists_each_pipeline_with_its_state() {
        let project = Project {
            path: std::path::PathBuf::from("/tmp/shop"),
            real_path: std::path::PathBuf::from("/tmp/shop"),
            database: crate::project::Database::Sqlite("/tmp/x.db".into()),
        };
        let rows = vec![
            PipelineRow {
                uuid: "daily_sales".into(),
                health: Ok(sample()),
            },
            PipelineRow {
                uuid: "broken".into(),
                health: Err("The database could not be read".into()),
            },
        ];
        let mut terminal = Terminal::new(TestBackend::new(110, 12)).unwrap();
        terminal
            .draw(|frame| draw_list(frame, &project, &rows, 0, DARK, Instant::now()))
            .unwrap();
        let buffer = terminal.backend().buffer().clone();
        let text: String = (0..12)
            .map(|y| {
                (0..110)
                    .map(|x| buffer[(x, y)].symbol().to_string())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");
        for expected in [
            "shop",
            "2 pipelines",
            "1 failing",
            "daily_sales",
            "failing",
            "broken",
        ] {
            assert!(text.contains(expected), "{expected} missing:\n{text}");
        }
    }

    /// The buffer as ANSI true-color text, to look at a screen (`cargo test screens --
    /// --ignored`, written to $`MAGE_TUI_SCREENS`).
    fn ansi(buffer: &ratatui::buffer::Buffer) -> String {
        let area = buffer.area;
        let mut out = String::new();
        for y in 0..area.height {
            for x in 0..area.width {
                let cell = &buffer[(x, y)];
                let code = |color: Color, layer: u8| match color {
                    Color::Rgb(r, g, b) => format!("\x1b[{layer};2;{r};{g};{b}m"),
                    _ => String::new(),
                };
                out.push_str(&code(cell.fg, 38));
                out.push_str(&code(cell.bg, 48));
                if cell.modifier.contains(Modifier::BOLD) {
                    out.push_str("\x1b[1m");
                }
                out.push_str(cell.symbol());
                out.push_str("\x1b[0m");
            }
            out.push('\n');
        }
        out
    }

    #[test]
    #[ignore = "writes screen captures to MAGE_TUI_SCREENS; run by hand"]
    fn screens() {
        let Some(folder) = std::env::var_os("MAGE_TUI_SCREENS") else {
            return;
        };
        let folder = std::path::PathBuf::from(folder);
        let mut terminal = Terminal::new(TestBackend::new(110, 30)).unwrap();
        let state: State = Ok(sample());
        terminal
            .draw(|frame| draw(frame, &state, DARK, Instant::now()))
            .unwrap();
        std::fs::write(folder.join("health.ans"), ansi(terminal.backend().buffer())).unwrap();
        let project = Project {
            path: std::path::PathBuf::from("/tmp/shop"),
            real_path: std::path::PathBuf::from("/tmp/shop"),
            database: crate::project::Database::Sqlite("/tmp/x.db".into()),
        };
        let mut healthy = sample();
        healthy.pipeline = "daily_sales".into();
        healthy.state = "healthy".into();
        let rows = vec![
            PipelineRow {
                uuid: "daily_sales".into(),
                health: Ok(healthy),
            },
            PipelineRow {
                uuid: "orders_sync".into(),
                health: Ok(sample()),
            },
        ];
        let mut terminal = Terminal::new(TestBackend::new(110, 14)).unwrap();
        terminal
            .draw(|frame| draw_list(frame, &project, &rows, 0, DARK, Instant::now()))
            .unwrap();
        std::fs::write(folder.join("tui.ans"), ansi(terminal.backend().buffer())).unwrap();
    }

    #[test]
    fn escapes_are_taken_out_for_the_graph() {
        assert_eq!(strip_ansi("\x1b[1;95mload\x1b[0m ← x"), "load ← x");
    }

    #[test]
    fn a_small_terminal_says_so() {
        assert!(screen(50, 10).contains("at least 60 x 20"));
    }
}
