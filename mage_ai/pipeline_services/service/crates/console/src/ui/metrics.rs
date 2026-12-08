//! Metrics, charts and how numbers fit their columns.

use super::{
    Axis, Chart, Color, Constraint, Dataset, Frame, GraphType, Layout, Line, Padding, Paragraph,
    PipelineSnapshot, Rect, Span, clean, palette, panel, percentile95, strong, style, symbols,
};

pub(crate) fn capacity(p: &PipelineSnapshot) -> f64 {
    if p.max_in_flight == 0 {
        return if p.in_flight == 0 { 0.0 } else { 1.0 };
    }
    (f64::from(p.in_flight) / f64::from(p.max_in_flight)).min(1.0)
}

pub(crate) fn draw_metrics(frame: &mut Frame, area: Rect, p: &PipelineSnapshot) {
    let cards = Layout::horizontal([Constraint::Ratio(1, 4); 4])
        .spacing(1)
        .split(area);
    metric(
        frame,
        cards[0],
        "Succeeded",
        &p.runs_succeeded.to_string(),
        "service lifetime",
        palette().ice,
    );
    metric(
        frame,
        cards[1],
        "Failed",
        &p.runs_failed.to_string(),
        "service lifetime",
        if p.runs_failed > 0 {
            palette().error
        } else {
            palette().muted
        },
    );
    metric(
        frame,
        cards[2],
        "In flight",
        &p.in_flight.to_string(),
        "active runs",
        palette().lavender,
    );
    metric(
        frame,
        cards[3],
        "Queued",
        &p.queued.to_string(),
        "waiting runs",
        if p.queued > 0 {
            palette().warning
        } else {
            palette().text
        },
    );
}

pub(crate) fn metric(
    frame: &mut Frame,
    area: Rect,
    label: &str,
    value: &str,
    caption: &str,
    color: Color,
) {
    let block = panel(format!(" {label} ")).padding(Padding::horizontal(1));
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if inner.height >= 4 && value.len() * 4 <= usize::from(inner.width) {
        let digits: [&[&str; 3]; 10] = [
            &["█▀█", "█ █", "▀▀▀"],
            &["▄█ ", " █ ", "▄█▄"],
            &["▀▀█", "█▀▀", "▀▀▀"],
            &["▀▀█", " ▀█", "▀▀▀"],
            &["█ █", "▀▀█", "  ▀"],
            &["█▀▀", "▀▀█", "▀▀▀"],
            &["█▀▀", "█▀█", "▀▀▀"],
            &["▀▀█", "  █", "  ▀"],
            &["█▀█", "█▀█", "▀▀▀"],
            &["█▀█", "▀▀█", "▀▀▀"],
        ];
        let lines: Vec<Line> = (0..3)
            .map(|row| {
                Line::from(
                    value
                        .bytes()
                        .map(|digit| digits[usize::from(digit - b'0')][row])
                        .collect::<Vec<_>>()
                        .join(" "),
                )
                .style(strong(color))
            })
            .chain(std::iter::once(
                Line::from(caption.to_owned()).style(style(palette().muted)),
            ))
            .collect();
        frame.render_widget(Paragraph::new(lines), inner);
    } else {
        frame.render_widget(
            Paragraph::new(vec![
                Line::from(Span::styled(
                    number_text(value.parse::<u128>().unwrap_or(0), inner.width),
                    strong(color),
                )),
                Line::from(Span::styled(
                    match caption {
                        "service lifetime" => "lifetime",
                        "active runs" => "active",
                        "waiting runs" => "waiting",
                        "messages behind" => "behind",
                        _ => caption,
                    }
                    .to_owned(),
                    style(palette().muted),
                )),
            ]),
            inner,
        );
    }
}

pub(crate) fn draw_charts(frame: &mut Frame, area: Rect, p: &PipelineSnapshot) {
    let columns = Layout::horizontal([Constraint::Ratio(1, 2); 2])
        .spacing(1)
        .split(area);
    let duration = percentile95(&p.latency_ms).map_or("n/a".into(), |v| {
        format!(
            "{} ms",
            number_text(u128::from(v), columns[0].width.saturating_sub(25))
        )
    });
    series(
        frame,
        columns[0],
        &p.latency_ms,
        format!(" Run duration / p95 {duration} "),
        &format!("{} completions · order →", p.latency_ms.len()),
        palette().purple,
    );
    let unit = window_unit(p.window_seconds);
    let latest = p.throughput.last().map_or("n/a".into(), |v| {
        format!(
            "{} runs/{unit}",
            number_text(u128::from(*v), columns[1].width.saturating_sub(24))
        )
    });
    series(
        frame,
        columns[1],
        &p.throughput,
        format!(" Throughput / {latest} "),
        &format!("{} windows of 1 {unit} →", p.throughput.len()),
        palette().ice,
    );
}

pub(crate) fn window_unit(seconds: u64) -> &'static str {
    match seconds {
        0 | 1 => "s",
        60 => "min",
        3600 => "h",
        _ => "window",
    }
}

pub(crate) fn series(
    frame: &mut Frame,
    area: Rect,
    values: &[u64],
    title: String,
    caption: &str,
    color: Color,
) {
    let block = panel(title)
        .title_style(strong(color))
        .title_bottom(
            Line::from(Span::styled(format!(" {caption} "), style(palette().muted)))
                .right_aligned(),
        )
        .padding(Padding::new(1, 1, 1, 0));
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if values.is_empty() {
        frame.render_widget(
            Paragraph::new("No samples").style(style(palette().muted)),
            inner,
        );
        return;
    }
    let peak = values.iter().copied().max().unwrap_or(0).max(1);
    let points: Vec<(f64, f64)> = values
        .iter()
        .enumerate()
        .map(|(i, value)| {
            (
                i as f64,
                (u128::from(*value) * 1_000 / u128::from(peak)) as f64,
            )
        })
        .collect();
    let end = values.len().saturating_sub(1).max(1) as f64;
    let middle = [(0.0, 500.0), (end, 500.0)];
    let datasets = vec![
        Dataset::default()
            .marker(symbols::Marker::Braille)
            .graph_type(GraphType::Line)
            .style(style(palette().border))
            .data(&middle),
        Dataset::default()
            .marker(symbols::Marker::Braille)
            .graph_type(if values.len() == 1 {
                GraphType::Scatter
            } else {
                GraphType::Line
            })
            .style(style(color))
            .data(&points),
    ];
    frame.render_widget(
        Chart::new(datasets)
            .style(style(palette().text).bg(palette().panel))
            .x_axis(
                Axis::default()
                    .bounds([0.0, end])
                    .style(style(palette().border))
                    .labels([
                        Span::styled("first", style(palette().muted)),
                        Span::styled("latest", style(palette().muted)),
                    ]),
            )
            .y_axis(
                Axis::default()
                    .bounds([0.0, 1_000.0])
                    .style(style(palette().border))
                    .labels(if inner.height < 7 {
                        vec![
                            Span::styled("0", style(palette().muted)),
                            Span::styled(short_number(peak), style(palette().muted)),
                        ]
                    } else {
                        vec!["0".to_owned(), short_number(peak / 2), short_number(peak)]
                            .into_iter()
                            .map(|value| Span::styled(value, style(palette().muted)))
                            .collect()
                    }),
            ),
        inner,
    );
}

pub(crate) fn number_text(value: u128, width: u16) -> String {
    let exact = value.to_string();
    if exact.len() <= usize::from(width) {
        return exact;
    }
    for precision in (0..=2).rev() {
        let abbreviated = format!("≈{:.*e}", precision, value as f64);
        if abbreviated.chars().count() <= usize::from(width) {
            return abbreviated;
        }
    }
    "…".into()
}

pub(crate) fn fit_text(value: &str, width: u16) -> String {
    let text = clean(value, 256);
    if Line::from(text.as_str()).width() <= usize::from(width) {
        return text;
    }
    let mut result = String::new();
    for c in text.chars() {
        if Line::from(format!("{result}{c}…")).width() > usize::from(width) {
            break;
        }
        result.push(c);
    }
    result.push('…');
    result
}

pub(crate) fn short_number(value: u64) -> String {
    number_text(u128::from(value), 6)
}
