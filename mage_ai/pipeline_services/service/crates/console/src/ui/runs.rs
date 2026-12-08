//! Schedules, recent runs and the selected run.

use super::{
    App, Cell, Color, Constraint, Frame, Layout, Line, LineGauge, Padding, Paragraph,
    PipelineSnapshot, Rect, Row, Span, Table, activity, capacity, clean, palette, panel,
    status_style, strong, style, symbols,
};

/// Milliseconds since the epoch of an RFC 3339 UTC time such as 2026-10-10T07:01:23.334Z.
pub(crate) fn unix_ms_of(text: &str) -> Option<i128> {
    let bytes = text.as_bytes();
    if bytes.len() < 19 || bytes[4] != b'-' || bytes[10] != b'T' {
        return None;
    }
    let number = |range: std::ops::Range<usize>| text.get(range)?.parse::<i64>().ok();
    let (year, month, day) = (number(0..4)?, number(5..7)?, number(8..10)?);
    let (hour, minute, second) = (number(11..13)?, number(14..16)?, number(17..19)?);
    let millis = if bytes.get(19) == Some(&b'.') {
        text.get(20..23)
            .and_then(|m| m.parse::<i64>().ok())
            .unwrap_or(0)
    } else {
        0
    };
    // Days from the civil date (Howard Hinnant's algorithm).
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(
        (i128::from(days) * 86_400 + i128::from(hour * 3600 + minute * 60 + second)) * 1000
            + i128::from(millis),
    )
}

pub(crate) fn duration_text(ms: u64) -> String {
    if ms < 1000 {
        format!("{ms} ms")
    } else if ms < 60_000 {
        format!("{:.1} s", ms as f64 / 1000.0)
    } else if ms < 3_600_000 {
        format!("{}m {:02}s", ms / 60_000, (ms % 60_000) / 1000)
    } else {
        format!("{}h {:02}m", ms / 3_600_000, (ms % 3_600_000) / 60_000)
    }
}

/// When the next scheduled run starts, or why none will.
pub(crate) fn schedule_text(app: &App, p: &PipelineSnapshot) -> Option<(String, Color)> {
    let snapshot = app.snapshot.as_ref()?;
    let active: Vec<_> = p
        .triggers
        .iter()
        .filter(|t| t.active && t.kind == "time")
        .collect();
    if active.is_empty() {
        return None;
    }
    if !snapshot.schedules_enabled {
        return Some(("schedules off".into(), palette().warning));
    }
    let now = i128::from(snapshot.sampled_at_unix_ms);
    let next = active
        .iter()
        .filter_map(|t| Some((t, unix_ms_of(t.next_run_at.as_deref()?)?)))
        .min_by_key(|(_, at)| *at)?;
    let wait = u64::try_from((next.1 - now).max(0)).unwrap_or(0);
    Some((
        format!(
            "next {} in {}",
            clean(&next.0.name, 40),
            duration_text(wait)
        ),
        palette().ice,
    ))
}

pub(crate) fn draw_recent_runs(frame: &mut Frame, area: Rect, p: &PipelineSnapshot) {
    let rows = p.recent_runs.iter().map(|run| {
        let (mark, color) = match run.status {
            mage_service_core::protocol::RunStatus::Completed => ("✓ completed", palette().green),
            mage_service_core::protocol::RunStatus::Failed => ("✗ failed", palette().error),
            mage_service_core::protocol::RunStatus::Cancelled => ("■ cancelled", palette().warning),
            mage_service_core::protocol::RunStatus::Running => ("● running", palette().purple),
            mage_service_core::protocol::RunStatus::Queued => ("○ queued", palette().muted),
        };
        let started = run
            .started_at
            .as_deref()
            .unwrap_or(&run.created_at)
            .get(5..19)
            .unwrap_or("")
            .replace('T', " ");
        Row::new(vec![
            Cell::from(mark).style(style(color)),
            Cell::from(clean(&run.source, 40)).style(style(palette().muted)),
            Cell::from(started),
            Cell::from(run.duration_ms.map(duration_text).unwrap_or_default()),
            Cell::from(clean(run.error.as_deref().unwrap_or(""), 300))
                .style(style(palette().error)),
        ])
    });
    let table = Table::new(
        rows,
        [
            // Status, start and duration keep their width; the source and the error
            // take what is left, so a narrow panel never cuts the start time.
            Constraint::Length(11),
            Constraint::Fill(1),
            Constraint::Length(14),
            Constraint::Length(8),
            Constraint::Fill(1),
        ],
    )
    .header(
        Row::new(["Status", "Started by", "Started UTC", "Duration", "Error"])
            .style(style(palette().muted))
            .bottom_margin(1),
    )
    .column_spacing(1)
    .block(
        panel(format!(" Recent runs / {} ", clean(&p.id, 60)))
            .title_bottom(
                Line::from(Span::styled(" newest first ", style(palette().muted))).right_aligned(),
            )
            .padding(Padding::new(1, 1, 1, 0)),
    );
    frame.render_widget(table, area);
}

pub(crate) fn draw_selected(frame: &mut Frame, area: Rect, app: &App) {
    let Some(p) = app.selected_pipeline() else {
        return;
    };
    let columns = Layout::horizontal([Constraint::Percentage(62), Constraint::Min(20)]).split(area);
    frame.render_widget(
        Paragraph::new(vec![
            Line::from(vec![
                Span::styled(
                    format!("{:02} / ", app.selected + 1),
                    style(palette().purple),
                ),
                Span::styled(clean(&p.id, 100), strong(palette().text)),
            ]),
            Line::from(vec![
                Span::styled(
                    format!(
                        "{} {}",
                        if p.in_flight > 0 {
                            activity(app)
                        } else {
                            "●"
                        },
                        clean(&p.status, 24)
                    ),
                    status_style(&p.status),
                ),
                Span::styled(
                    format!("   config revision {}", p.config_revision),
                    style(palette().muted),
                ),
            ])
            .spans
            .into_iter()
            .chain(
                schedule_text(app, p)
                    .map(|(text, color)| Span::styled(format!("   ·   {text}"), style(color))),
            )
            .collect::<Vec<_>>()
            .into(),
        ]),
        columns[0],
    );
    let right = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Min(0),
    ])
    .split(columns[1]);
    if let Some(stream) = &p.stream {
        frame.render_widget(
            Paragraph::new(vec![
                Line::from(vec![
                    Span::styled("Reads  ", style(palette().muted)),
                    Span::styled(clean(&stream.source, 60), style(palette().text)),
                ]),
                Line::from(vec![
                    Span::styled("Writes ", style(palette().muted)),
                    Span::styled(clean(&stream.sinks.join(", "), 80), style(palette().text)),
                ]),
            ]),
            columns[1],
        );
        return;
    }
    frame.render_widget(
        Paragraph::new(format!(
            "Active / limit   {} / {}",
            p.in_flight, p.max_in_flight
        ))
        .style(style(palette().muted)),
        right[0],
    );
    frame.render_widget(
        LineGauge::default()
            .filled_style(style(if p.in_flight > p.max_in_flight {
                palette().warning
            } else {
                palette().purple
            }))
            .unfilled_style(style(palette().border))
            .filled_symbol(symbols::line::THICK.horizontal)
            .unfilled_symbol(symbols::line::THICK.horizontal)
            .label("")
            .ratio(capacity(p)),
        right[1],
    );
}
