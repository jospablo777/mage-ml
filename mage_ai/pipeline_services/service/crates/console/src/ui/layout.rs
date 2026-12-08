//! The compact view, the footer, help and the confirmation dialog.

use super::{
    App, Block, Borders, Clear, Constraint, ControlCommand, Frame, Layout, Line, Mode, Padding,
    Paragraph, Rect, Span, Style, Wrap, activity, clean, draw_charts, draw_metrics,
    draw_stream_charts, draw_stream_metrics, fit_text, palette, panel, strong, style,
};

pub(crate) fn draw_compact(frame: &mut Frame, area: Rect, app: &App) {
    let Some(p) = app.selected_pipeline() else {
        frame.render_widget(
            Paragraph::new("Awaiting pipeline data").block(panel(" Pipelines ")),
            area,
        );
        return;
    };
    let charts_height = if area.height >= 17 { 8 } else { 0 };
    let rows = Layout::vertical([
        Constraint::Length(3),
        Constraint::Length(4),
        Constraint::Length(charts_height),
        Constraint::Min(1),
    ])
    .split(area);
    let total = app.snapshot.as_ref().map_or(0, |s| s.pipelines.len());
    let top = Layout::horizontal([Constraint::Min(20), Constraint::Length(16)]).split(Rect::new(
        rows[0].x,
        rows[0].y,
        rows[0].width,
        1,
    ));
    frame.render_widget(
        Paragraph::new(format!(
            " {:02}/{total:02}  {}",
            app.selected + 1,
            fit_text(&p.id, top[0].width.saturating_sub(8))
        ))
        .style(strong(palette().lavender)),
        top[0],
    );
    frame.render_widget(
        Paragraph::new(format!(
            "{} {}",
            if p.in_flight > 0 {
                activity(app)
            } else {
                "●"
            },
            fit_text(&p.status, 13)
        ))
        .style(status_style(&p.status))
        .right_aligned(),
        top[1],
    );
    let detail = match &p.stream {
        Some(stream) => format!(
            " ↑↓ select   {} → {}",
            clean(&stream.source, 40),
            clean(&stream.sinks.join(", "), 60)
        ),
        None => format!(
            " ↑↓ select   Active / limit {}/{}   config {}",
            p.in_flight, p.max_in_flight, p.config_revision
        ),
    };
    frame.render_widget(
        Paragraph::new(fit_text(&detail, rows[0].width)).style(style(palette().muted)),
        Rect::new(rows[0].x, rows[0].y + 1, rows[0].width, 1),
    );
    if let Some(stream) = &p.stream {
        draw_stream_metrics(frame, rows[1], stream);
        if charts_height > 0 {
            draw_stream_charts(frame, rows[2], stream);
        }
        let (title, text, color) = match &stream.last_error {
            Some(error) => ("Last error", clean(error, 1_024), palette().error),
            None => ("No errors", String::new(), palette().muted),
        };
        frame.render_widget(
            Paragraph::new(vec![
                Line::from(Span::styled(title, strong(color))),
                Line::from(text),
            ])
            .wrap(Wrap { trim: false }),
            rows[3],
        );
        return;
    }
    draw_metrics(frame, rows[1], p);
    if charts_height > 0 {
        draw_charts(frame, rows[2], p);
    }
    let error = p
        .last_error
        .as_ref()
        .map_or("No failure detail supplied".to_owned(), |e| clean(e, 1_024));
    frame.render_widget(
        Paragraph::new(vec![
            Line::from(Span::styled(
                "Last recorded failure",
                strong(if p.last_error.is_some() {
                    palette().error
                } else {
                    palette().muted
                }),
            )),
            Line::from(error),
        ])
        .wrap(Wrap { trim: false }),
        rows[3],
    );
}

pub(crate) fn draw_footer(frame: &mut Frame, area: Rect, app: &App) {
    let key = |text: &'static str| {
        Span::styled(
            format!(" {text} "),
            strong(palette().lavender).bg(palette().selected),
        )
    };
    let mut hints = vec![
        key("↑↓"),
        Span::styled(" pipeline  ", style(palette().muted)),
    ];
    if area.width >= 100 {
        hints.extend([
            key("p"),
            Span::styled(" pause/resume  ", style(palette().muted)),
            key("+/-"),
            Span::styled(" limit  ", style(palette().muted)),
        ]);
    }
    hints.extend([
        key("m"),
        Span::styled(
            if app.reduced_motion {
                " motion off  "
            } else {
                " motion on  "
            },
            style(palette().muted),
        ),
        key("?"),
        Span::styled(" help  ", style(palette().muted)),
        key("q"),
        Span::styled(" quit", style(palette().muted)),
    ]);
    let message = if app.mode == Mode::Demo && app.message.starts_with("Connected.") {
        "Fixture values. Select a pipeline to inspect its metrics.".to_owned()
    } else {
        clean(&app.message, 350)
    };
    frame.render_widget(
        Paragraph::new(vec![
            Line::from(hints),
            Line::from(Span::styled(
                message,
                style(if app.retry_request.is_some() {
                    palette().warning
                } else {
                    palette().muted
                }),
            )),
        ])
        .block(
            Block::default()
                .borders(Borders::TOP)
                .border_style(style(palette().border)),
        ),
        area,
    );
}

pub(crate) fn status_style(status: &str) -> Style {
    strong(match status {
        "running" | "ready" | "succeeded" => palette().green,
        "failed" | "degraded" => palette().error,
        "paused" | "draining" | "starting" => palette().warning,
        _ => palette().muted,
    })
}

pub(crate) fn centered(area: Rect, width: u16, height: u16) -> Rect {
    let width = width.min(area.width.saturating_sub(2));
    let height = height.min(area.height.saturating_sub(2));
    Rect::new(
        area.x + (area.width - width) / 2,
        area.y + (area.height - height) / 2,
        width,
        height,
    )
}

pub(crate) fn draw_help(frame: &mut Frame) {
    let area = centered(frame.area(), 78, 18);
    frame.render_widget(Clear, area);
    frame.render_widget(
        Paragraph::new(vec![
            Line::from("↑↓ / j k  Select a pipeline"),
            Line::from("p         Review pause or resume admission"),
            Line::from("+ / -     Review concurrency change (1..16)"),
            Line::from("Enter     Submit reviewed request"),
            Line::from("Esc       Dismiss without submitting"),
            Line::from("r         Review retry after unknown delivery"),
            Line::from("m         Toggle reduced motion"),
            Line::from("? / Esc   Close help       q / Ctrl-C  Quit"),
            Line::from(""),
            Line::from(Span::styled("Metric definitions", strong(palette().ice))),
            Line::from("Duration: completed runs, includes failures."),
            Line::from("Throughput: finished runs per 1-minute window."),
            Line::from("Counters: service lifetime. Missing data: n/a."),
            Line::from("Pause stops admission. Active runs continue."),
        ])
        .block(
            panel(" MageML / keyboard reference ")
                .border_style(style(palette().purple))
                .title_bottom(
                    Line::from(Span::styled(" ? / Esc close ", strong(palette().lavender)))
                        .right_aligned(),
                )
                .padding(Padding::horizontal(1)),
        ),
        area,
    );
}

pub(crate) fn draw_confirmation(frame: &mut Frame, app: &App) {
    let Some(request) = &app.pending else { return };
    let command = match &request.command {
        ControlCommand::Pause {} => "Pause new admission; active runs continue".to_owned(),
        ControlCommand::Resume {} => "Resume admission under current capacity limits".to_owned(),
        ControlCommand::SetConcurrency { max_in_flight } => {
            format!("Set max in flight to {max_in_flight}; active runs continue")
        }
    };
    let area = centered(frame.area(), 78, 18);
    frame.render_widget(Clear, area);
    frame.render_widget(
        Paragraph::new(vec![
            Line::from(Span::styled(
                format!("Pipeline: {}", clean(&request.pipeline_id, 256)),
                strong(palette().text),
            )),
            Line::from(""),
            Line::from(Span::styled(command, style(palette().warning))),
            Line::from(format!(
                "Expected config revision: {}",
                request.expected_config_revision
            )),
            Line::from(format!("Request ID: {}", clean(&request.request_id, 100))),
        ])
        .wrap(Wrap { trim: false })
        .block(
            panel(" Review control request ")
                .border_style(style(palette().warning))
                .title_bottom(
                    Line::from(Span::styled(
                        if app.can_control() {
                            " Enter submit · Esc dismiss "
                        } else {
                            " Submission unavailable · Esc dismiss "
                        },
                        strong(palette().warning),
                    ))
                    .centered(),
                )
                .padding(Padding::horizontal(1)),
        ),
        area,
    );
}

pub(crate) fn percentile95(values: &[u64]) -> Option<u64> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    sorted.get((sorted.len() * 95).div_ceil(100) - 1).copied()
}
