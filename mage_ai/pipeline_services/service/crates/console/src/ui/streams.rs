//! The overview, a failure, and the panels of a stream (lag, partitions, health).

use super::{
    App, Cell, Color, Constraint, Frame, Layout, Line, Padding, Paragraph, PipelineSnapshot, Rect,
    Row, Span, StreamSnapshot, Style, Table, TableState, Wrap, clean, metric, number_text, palette,
    panel, series, short_number, status_style, strong, style,
};

pub(crate) fn draw_overview(frame: &mut Frame, area: Rect, app: &App) {
    let Some(snapshot) = &app.snapshot else {
        return;
    };
    let rows = snapshot.pipelines.iter().map(|p| {
        Row::new(vec![
            Cell::from(clean(&p.id, 80)),
            Cell::from(clean(&p.status, 24)).style(status_style(&p.status)),
            Cell::from(number_text(u128::from(p.runs_succeeded), 6)).style(style(palette().ice)),
            Cell::from(number_text(u128::from(p.runs_failed), 6)).style(style(
                if p.runs_failed > 0 {
                    palette().error
                } else {
                    palette().muted
                },
            )),
        ])
    });
    let table = Table::new(
        rows,
        [
            Constraint::Min(18),
            Constraint::Length(8),
            Constraint::Length(6),
            Constraint::Length(6),
        ],
    )
    .header(
        Row::new(["Pipeline", "Status", "Pass", "Fail"])
            .style(style(palette().muted))
            .bottom_margin(1),
    )
    .column_spacing(1)
    .row_highlight_style(Style::default().bg(palette().selected))
    .highlight_symbol("▎ ")
    .block(
        panel(format!(" Service overview ({}) ", snapshot.pipelines.len()))
            .title_bottom(
                Line::from(Span::styled(" service lifetime ", style(palette().muted)))
                    .right_aligned(),
            )
            .padding(Padding::new(1, 1, 1, 0)),
    );
    let mut state = TableState::default().with_selected(Some(app.selected));
    frame.render_stateful_widget(table, area, &mut state);
}

pub(crate) fn draw_failure(frame: &mut Frame, area: Rect, p: &PipelineSnapshot) {
    let color = if p.last_error.is_some() {
        palette().error
    } else {
        palette().muted
    };
    let mut lines = vec![
        Line::from(Span::styled(
            if p.last_error.is_some() {
                "!  Last recorded failure"
            } else {
                "No failure detail supplied"
            },
            strong(color),
        )),
        Line::from(""),
    ];
    if let Some(error) = &p.last_error {
        lines.push(Line::from(Span::styled(
            clean(error, 1_024),
            style(palette().text),
        )));
    }
    frame.render_widget(
        Paragraph::new(lines)
            .wrap(Wrap { trim: false })
            .block(panel(" Failure detail ").padding(Padding::new(1, 1, 1, 0))),
        area,
    );
}

pub(crate) fn total_lag(stream: &StreamSnapshot) -> u64 {
    stream
        .lag
        .values()
        .map(|v| ((*v).max(0)).cast_unsigned())
        .sum()
}

pub(crate) fn draw_stream_metrics(frame: &mut Frame, area: Rect, stream: &StreamSnapshot) {
    let cards = Layout::horizontal([Constraint::Ratio(1, 4); 4])
        .spacing(1)
        .split(area);
    let last = |series: &[u64]| series.last().copied().unwrap_or(0);
    metric(
        frame,
        cards[0],
        "In",
        &last(&stream.rate_in).to_string(),
        "messages/s",
        palette().ice,
    );
    metric(
        frame,
        cards[1],
        "Out",
        &last(&stream.rate_out).to_string(),
        "messages/s",
        palette().lavender,
    );
    let lag = total_lag(stream);
    metric(
        frame,
        cards[2],
        "Lag",
        &lag.to_string(),
        "messages behind",
        if lag > 10_000 {
            palette().warning
        } else {
            palette().text
        },
    );
    metric(
        frame,
        cards[3],
        "Dead letters",
        &stream.dead_lettered_batches.to_string(),
        "batches",
        if stream.dead_lettered_batches > 0 {
            palette().error
        } else {
            palette().muted
        },
    );
}

pub(crate) fn draw_stream_charts(frame: &mut Frame, area: Rect, stream: &StreamSnapshot) {
    let columns = Layout::horizontal([Constraint::Ratio(1, 2); 2])
        .spacing(1)
        .split(area);
    let per_second = |series: &[u64], width: u16| {
        series.last().map_or("n/a".into(), |v| {
            format!(
                "{}/s",
                number_text(u128::from(*v), width.saturating_sub(24))
            )
        })
    };
    series(
        frame,
        columns[0],
        &stream.rate_in,
        format!(
            " Messages in / {} ",
            per_second(&stream.rate_in, columns[0].width)
        ),
        &format!("{} s →", stream.rate_in.len()),
        palette().ice,
    );
    series(
        frame,
        columns[1],
        &stream.rate_out,
        format!(
            " Messages out / {} ",
            per_second(&stream.rate_out, columns[1].width)
        ),
        &format!("{} s →", stream.rate_out.len()),
        palette().lavender,
    );
}

pub(crate) fn draw_partitions(
    frame: &mut Frame,
    area: Rect,
    p: &PipelineSnapshot,
    stream: &StreamSnapshot,
) {
    let lag = total_lag(stream);
    let block = panel(format!(
        " Partitions ({}) / lag {} ",
        stream.assigned,
        short_number(lag)
    ))
    .title_bottom(
        Line::from(Span::styled(
            format!(" {} batches since start ", short_number(stream.batches)),
            style(palette().muted),
        ))
        .right_aligned(),
    )
    .padding(Padding::new(1, 1, 1, 0));
    let inner = block.inner(area);
    frame.render_widget(block, area);
    let mut lines = vec![Line::from(vec![
        Span::styled(clean(&stream.source, 40), style(palette().ice)),
        Span::styled(
            format!("  →  {} blocks  →  ", p.blocks.len()),
            style(palette().muted),
        ),
        Span::styled(
            clean(&stream.sinks.join(", "), 60),
            style(palette().lavender),
        ),
    ])];
    lines.push(Line::from(""));
    if stream.assigned == 0 && stream.state == "running" {
        lines.push(Line::from(Span::styled(
            "This instance reads no partition yet. With more instances than partitions, the \
             extra ones wait.",
            style(palette().warning),
        )));
    } else if stream.lag.is_empty() {
        lines.push(Line::from(Span::styled(
            "No lag reported yet",
            style(palette().muted),
        )));
    } else {
        let peak = stream.lag.values().copied().max().unwrap_or(0).max(1);
        let width = usize::from(inner.width.saturating_sub(18)).max(4);
        for (partition, value) in stream.lag.iter().take(usize::from(inner.height)) {
            let filled =
                usize::try_from(value.max(&0) * i64::try_from(width).unwrap_or(i64::MAX) / peak)
                    .unwrap_or(0);
            lines.push(Line::from(vec![
                Span::styled(format!("p{partition:<4}"), style(palette().muted)),
                Span::styled("█".repeat(filled), style(palette().purple)),
                Span::styled(
                    "·".repeat(width.saturating_sub(filled)),
                    style(palette().border),
                ),
                Span::styled(
                    format!(" {:>8}", short_number(((*value).max(0)).cast_unsigned())),
                    style(palette().text),
                ),
            ]));
        }
    }
    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }), inner);
}

pub(crate) fn draw_stream_health(frame: &mut Frame, area: Rect, stream: &StreamSnapshot) {
    let row = |label: &str, value: String, color: Color| {
        Line::from(vec![
            Span::styled(format!("{label:<14}"), style(palette().muted)),
            Span::styled(value, strong(color)),
        ])
    };
    let mut lines = vec![
        row(
            "State",
            stream.state.clone(),
            status_style(&stream.state).fg.unwrap_or(palette().text),
        ),
        row(
            "Retries",
            short_number(stream.retries),
            if stream.retries > 0 {
                palette().warning
            } else {
                palette().text
            },
        ),
        row(
            "Alerts",
            short_number(stream.alerts),
            if stream.alerts > 0 {
                palette().warning
            } else {
                palette().text
            },
        ),
        Line::from(""),
    ];
    match &stream.last_error {
        Some(error) => {
            lines.push(Line::from(Span::styled(
                "!  Last error",
                strong(palette().error),
            )));
            lines.push(Line::from(Span::styled(
                clean(error, 1_024),
                style(palette().text),
            )));
        }
        None => lines.push(Line::from(Span::styled(
            "No errors",
            style(palette().muted),
        ))),
    }
    frame.render_widget(
        Paragraph::new(lines)
            .wrap(Wrap { trim: false })
            .block(panel(" Health ").padding(Padding::new(1, 1, 1, 0))),
        area,
    );
}
