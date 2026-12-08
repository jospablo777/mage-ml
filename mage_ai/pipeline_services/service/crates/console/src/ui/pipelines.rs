//! The rail of pipelines, their list, details and monitors.

use super::{
    App, Color, Constraint, Frame, Layout, Line, List, ListItem, ListState, Mode, Padding,
    Paragraph, PipelineSnapshot, Rect, Span, Style, activity, clean, control_label, draw_charts,
    draw_failure, draw_metrics, draw_overview, draw_partitions, draw_recent_runs, draw_selected,
    draw_stream_charts, draw_stream_health, draw_stream_metrics, fit_text, number_text, palette,
    panel, short_number, status_style, strong, style, total_lag,
};

pub(crate) fn draw_rail(frame: &mut Frame, area: Rect, app: &App) {
    let mut tall = area.height >= 30;
    // Model rollouts, two lines each, as many as fit under the pipelines, the totals and the
    // queue. The session panel gives way when not even one would fit beside it.
    let rollouts = app.snapshot.as_ref().map_or(0, |s| {
        s.models.iter().filter(|m| m.rollout.is_some()).count()
    });
    let fitting = |session: u16| {
        let room = area.height.saturating_sub(12 + 1 + 8 + session);
        rollouts
            .min(ROLLOUT_ROWS)
            .min(usize::from(room.saturating_sub(2) / 2))
    };
    let mut shown = fitting(if tall { 8 } else { 0 });
    if shown == 0 && tall && rollouts > 0 {
        tall = false;
        shown = fitting(0);
    }
    let rollout_height = if shown > 0 {
        u16::try_from(shown).unwrap_or(u16::MAX) * 2 + 2
    } else {
        0
    };
    let rows = Layout::vertical([
        Constraint::Min(12),
        Constraint::Length(1),
        Constraint::Length(8),
        Constraint::Length(rollout_height),
        Constraint::Length(u16::from(tall)),
        Constraint::Length(if tall { 7 } else { 0 }),
    ])
    .split(area);
    draw_pipelines(frame, rows[0], app);
    let Some(snapshot) = &app.snapshot else {
        return;
    };
    if rollout_height > 0 {
        draw_rollouts(frame, rows[3], snapshot, shown);
    }
    let rows = [rows[0], rows[1], rows[2], rows[4], rows[5]];
    let active: u64 = snapshot
        .pipelines
        .iter()
        .map(|p| u64::from(p.in_flight))
        .sum();
    let queued: u64 = snapshot.pipelines.iter().map(|p| u64::from(p.queued)).sum();
    let paused = snapshot
        .pipelines
        .iter()
        .filter(|p| p.status == "paused")
        .count();
    let failures: u128 = snapshot
        .pipelines
        .iter()
        .map(|p| u128::from(p.runs_failed))
        .sum();
    frame.render_widget(
        Paragraph::new(vec![
            summary_line("Active runs", &active.to_string(), palette().ice),
            summary_line(
                "Queued runs",
                &queued.to_string(),
                if queued > 0 {
                    palette().warning
                } else {
                    palette().text
                },
            ),
            summary_line("Paused pipelines", &paused.to_string(), palette().warning),
            Line::from(""),
            summary_line(
                "Lifetime failures",
                &failures.to_string(),
                if failures > 0 {
                    palette().error
                } else {
                    palette().muted
                },
            ),
            summary_line(
                "Embedded models",
                &snapshot.models.len().to_string(),
                if snapshot.models.is_empty() {
                    palette().muted
                } else {
                    palette().lavender
                },
            ),
        ])
        .block(panel(" Service totals ").padding(Padding::horizontal(1))),
        rows[2],
    );
    if !tall {
        return;
    }
    let mut lines = vec![
        Line::from(Span::styled(control_label(app), strong(palette().lavender))),
        Line::from(Span::styled(
            if app.mode == Mode::Demo {
                "Fixture / no commands"
            } else {
                "Revision-checked commands"
            },
            style(palette().muted),
        )),
        Line::from(Span::styled(
            "?  keyboard reference",
            style(palette().muted),
        )),
    ];
    if rows[4].height >= 7 {
        lines.insert(2, Line::from(""));
        lines.push(Line::from(Span::styled(
            "q  close this console",
            style(palette().muted),
        )));
    }
    frame.render_widget(
        Paragraph::new(lines).block(panel(" Session ").padding(Padding::horizontal(1))),
        rows[4],
    );
}

/// The most model rollouts the rail lists.
const ROLLOUT_ROWS: usize = 3;

/// Two lines per model rollout: the model, its challenger and share, the step, and the status
/// in its color; a rolled-back one with why.
fn draw_rollouts(
    frame: &mut Frame,
    area: Rect,
    snapshot: &mage_service_core::protocol::Snapshot,
    shown: usize,
) {
    let lines: Vec<Line> = snapshot
        .models
        .iter()
        .filter_map(|model| model.rollout.as_ref().map(|r| (model, r)))
        .take(shown)
        .flat_map(|(model, rollout)| {
            let color = match rollout.status.as_str() {
                "canary" => palette().ice,
                "promoted" => palette().green,
                "rolled_back" => palette().error,
                "holding" | "paused" => palette().warning,
                _ => palette().muted,
            };
            let status = rollout.status.replace('_', " ");
            let width = (area.width as usize).saturating_sub(4);
            let name_width = width.saturating_sub(status.chars().count() + 1).max(1);
            let head = Line::from(vec![
                Span::styled(
                    format!("{:<name_width$} ", clean(&model.name, name_width)),
                    strong(palette().text),
                ),
                Span::styled(status, strong(color)),
            ]);
            let mut detail = vec![Span::styled(
                format!("  {} ", clean(&rollout.challenger, 8)),
                style(palette().lavender),
            )];
            if let (Some(reason), "rolled_back") = (&rollout.reason, rollout.status.as_str()) {
                detail.push(Span::styled(
                    clean(reason, width.saturating_sub(11)),
                    style(palette().muted),
                ));
            } else {
                detail.push(Span::styled(
                    format!("{:.0}% ", rollout.share * 100.0),
                    strong(palette().text),
                ));
                detail.push(Span::styled(
                    format!("step {}/{}", rollout.step, rollout.steps),
                    style(palette().muted),
                ));
            }
            [head, Line::from(detail)]
        })
        .collect();
    frame.render_widget(
        Paragraph::new(lines).block(panel(" Model rollouts ").padding(Padding::horizontal(1))),
        area,
    );
}

pub(crate) fn summary_line(label: &str, value: &str, color: Color) -> Line<'static> {
    Line::from(vec![
        Span::styled(format!("{label:<19}"), style(palette().muted)),
        Span::styled(
            number_text(value.parse::<u128>().unwrap_or(0), 6),
            strong(color),
        ),
    ])
}

pub(crate) fn draw_pipelines(frame: &mut Frame, area: Rect, app: &App) {
    let Some(snapshot) = &app.snapshot else {
        frame.render_widget(
            Paragraph::new("Awaiting snapshot").block(panel(" Pipelines ")),
            area,
        );
        return;
    };
    let items: Vec<ListItem> = snapshot
        .pipelines
        .iter()
        .enumerate()
        .map(|(index, p)| {
            let selected = index == app.selected;
            let mut lines = vec![
                Line::from(Span::styled(
                    fit_text(&p.id, area.width.saturating_sub(5)),
                    if selected {
                        strong(palette().text)
                    } else {
                        style(palette().text)
                    },
                )),
                Line::from(vec![
                    Span::styled(
                        format!(
                            "{} ",
                            if selected && p.in_flight > 0 {
                                activity(app)
                            } else {
                                "●"
                            }
                        ),
                        status_style(&p.status),
                    ),
                    Span::styled(clean(&p.status, 24), status_style(&p.status)),
                ]),
                Line::from(Span::styled(
                    match &p.stream {
                        Some(stream) => format!(
                            "{}/s · lag {}",
                            short_number(stream.rate_in.last().copied().unwrap_or(0)),
                            short_number(total_lag(stream))
                        ),
                        None => format!(
                            "{} active · {} queued",
                            number_text(u128::from(p.in_flight), 5),
                            number_text(u128::from(p.queued), 5)
                        ),
                    },
                    style(palette().muted),
                )),
            ];
            if area.height >= 15 {
                lines.push(Line::from(""));
            }
            ListItem::new(lines)
        })
        .collect();
    let mut state = ListState::default().with_selected(Some(app.selected));
    frame.render_stateful_widget(
        List::new(items)
            .block(
                panel(format!(" Pipelines / {} ", snapshot.pipelines.len()))
                    .title_bottom(
                        Line::from(Span::styled(" ↑↓ select ", style(palette().lavender)))
                            .right_aligned(),
                    )
                    .padding(Padding::new(0, 0, u16::from(area.height >= 15), 0)),
            )
            .highlight_symbol("▎ ")
            .highlight_style(Style::default().bg(palette().selected)),
        area,
        &mut state,
    );
}

pub(crate) fn draw_details(frame: &mut Frame, area: Rect, app: &App) {
    let Some(p) = app.selected_pipeline() else {
        frame.render_widget(
            Paragraph::new("No pipelines in this snapshot").block(panel(" Pipeline ")),
            area,
        );
        return;
    };
    let tall = area.height >= 30;
    let rows = Layout::vertical([
        Constraint::Length(3),
        Constraint::Length(if tall { 6 } else { 4 }),
        Constraint::Length(if tall { 13 } else { 8 }),
        Constraint::Min(5),
    ])
    .split(area);
    if let Some(stream) = &p.stream {
        draw_selected(frame, rows[0], app);
        draw_stream_metrics(frame, rows[1], stream);
        draw_stream_charts(frame, rows[2], stream);
        let columns = Layout::horizontal([
            Constraint::Percentage(59),
            Constraint::Length(1),
            Constraint::Min(24),
        ])
        .split(rows[3]);
        draw_partitions(frame, columns[0], p, stream);
        draw_stream_health(frame, columns[2], stream);
        return;
    }
    draw_selected(frame, rows[0], app);
    draw_metrics(frame, rows[1], p);
    draw_charts(frame, rows[2], p);
    let columns = Layout::horizontal([
        Constraint::Percentage(59),
        Constraint::Length(1),
        Constraint::Min(24),
    ])
    .split(rows[3]);
    if p.recent_runs.is_empty() {
        draw_overview(frame, columns[0], app);
    } else {
        draw_recent_runs(frame, columns[0], p);
    }
    if p.monitors.is_empty() {
        draw_failure(frame, columns[2], p);
    } else {
        // Two lines a monitor, the headline and the panel's frame, first; the failure
        // detail keeps three rows at least.
        let wanted = u16::try_from(p.monitors.len())
            .unwrap_or(u16::MAX)
            .saturating_mul(2)
            .saturating_add(3);
        let height = wanted.min(columns[2].height.saturating_sub(3));
        let right =
            Layout::vertical([Constraint::Length(height), Constraint::Fill(1)]).split(columns[2]);
        draw_monitors(frame, right[0], p);
        draw_failure(frame, right[1], p);
    }
}

pub(crate) fn monitor_color(result: &str) -> Color {
    match result {
        "pass" => palette().green,
        "warn" => palette().warning,
        "fail" | "error" => palette().error,
        _ => palette().muted,
    }
}

/// The monitors of the pipeline's blocks: the headline says whether any fails; each
/// monitor has its result, its recent runs as a strip, oldest first, and the first check
/// that did not pass.
pub(crate) fn draw_monitors(frame: &mut Frame, area: Rect, p: &PipelineSnapshot) {
    let failing = p
        .monitors
        .iter()
        .filter(|m| matches!(m.result.as_str(), "fail" | "error"))
        .count();
    let warning = p.monitors.iter().filter(|m| m.result == "warn").count();
    let (headline, color) = if failing > 0 {
        (
            format!("{failing} of {} failing", p.monitors.len()),
            palette().error,
        )
    } else if warning > 0 {
        (
            format!("{warning} of {} warning", p.monitors.len()),
            palette().warning,
        )
    } else if p.monitors.iter().all(|m| m.result == "none") {
        ("No run checked yet".to_string(), palette().muted)
    } else {
        ("No monitor failing".to_string(), palette().green)
    };
    let mut lines = vec![Line::from(Span::styled(headline, strong(color)))];
    for monitor in &p.monitors {
        let mut spans = vec![
            Span::styled(
                format!("{:<5} ", monitor.result),
                strong(monitor_color(&monitor.result)),
            ),
            Span::styled(clean(&monitor.name, 40), style(palette().text)),
            Span::raw(" "),
        ];
        spans.extend(
            monitor
                .history
                .iter()
                .map(|result| Span::styled("▮", style(monitor_color(result)))),
        );
        lines.push(Line::from(spans));
        lines.push(Line::from(Span::styled(
            format!(
                "      {}",
                clean(
                    monitor.detail.as_deref().unwrap_or("every check passed"),
                    200
                )
            ),
            style(palette().muted),
        )));
    }
    frame.render_widget(
        Paragraph::new(lines).block(panel(" Monitors ").padding(Padding::new(1, 1, 0, 0))),
        area,
    );
}
