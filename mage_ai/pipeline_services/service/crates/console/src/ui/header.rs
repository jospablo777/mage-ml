//! The header: connection, control, sample age, and the logo.

use super::*;

pub(crate) fn draw_header(frame: &mut Frame, area: Rect, app: &App, wide: bool) {
    let service = app
        .snapshot
        .as_ref()
        .map_or("Connecting".to_owned(), |s| clean(&s.service_id, 80));
    let revision = app
        .snapshot
        .as_ref()
        .map_or("Awaiting snapshot".to_owned(), |s| clean(&s.revision, 80));
    let simulated = app.mode == Mode::Demo || revision.starts_with("demo/");
    let (state, state_color) = connection_state(app);
    if wide {
        draw_logo(frame, Rect::new(area.x + 1, area.y + 1, 12, 4));
        frame.render_widget(
            Paragraph::new(vec![
                Line::from("█▄ ▄█ █  "),
                Line::from("█ ▀ █ █  "),
                Line::from("▀   ▀ ▀▀▀"),
            ])
            .style(strong(palette().rust_accent)),
            Rect::new(area.x + 14, area.y + 2, 9, 3),
        );
        frame.render_widget(
            Paragraph::new(vec![
                Line::from(vec![
                    Span::styled("Mage", strong(palette().text)),
                    Span::styled("ML", strong(palette().rust_accent)),
                ]),
                Line::from(Span::styled("pipeline console", style(palette().lavender))),
                Line::from(Span::styled("", style(palette().muted))),
            ]),
            Rect::new(area.x + 25, area.y + 2, 18, 3),
        );
        let columns = Layout::horizontal([Constraint::Min(30), Constraint::Length(32)]).split(
            Rect::new(area.x + 44, area.y + 1, area.width.saturating_sub(44), 4),
        );
        frame.render_widget(
            Paragraph::new(vec![
                Line::from(Span::styled(service, strong(palette().text))),
                Line::from(Span::styled(revision, style(palette().muted))),
                Line::from(vec![
                    Span::styled(
                        if simulated {
                            "simulated workload"
                        } else {
                            "exported service"
                        },
                        style(if simulated {
                            palette().warning
                        } else {
                            palette().lavender
                        }),
                    ),
                    Span::styled(
                        format!(
                            "  /  {} pipelines",
                            app.snapshot.as_ref().map_or(0, |s| s.pipelines.len())
                        ),
                        style(palette().muted),
                    ),
                ]),
            ]),
            columns[0],
        );
        frame.render_widget(
            Paragraph::new(vec![
                Line::from(Span::styled(
                    format!(" {} {state} ", activity(app)),
                    strong(state_color),
                )),
                Line::from(Span::styled(sample_age(app), style(palette().muted))),
                Line::from(Span::styled(control_label(app), style(palette().lavender))),
            ])
            .alignment(Alignment::Right),
            columns[1],
        );
    } else {
        let top = Rect::new(area.x, area.y, area.width, 1);
        let columns = Layout::horizontal([Constraint::Min(20), Constraint::Length(23)]).split(top);
        frame.render_widget(
            Paragraph::new(Line::from(vec![
                Span::styled(
                    " Mage ",
                    strong(Color::Rgb(249, 250, 252)).bg(Color::Rgb(125, 85, 236)),
                ),
                Span::styled("ML", strong(palette().rust_accent)),
                Span::styled(
                    format!(
                        "  {}",
                        fit_text(&service, columns[0].width.saturating_sub(10))
                    ),
                    strong(palette().lavender),
                ),
            ])),
            columns[0],
        );
        frame.render_widget(
            Paragraph::new(state)
                .style(strong(state_color))
                .right_aligned(),
            columns[1],
        );
        let bottom = Layout::horizontal([Constraint::Min(20), Constraint::Length(23)])
            .split(Rect::new(area.x, area.y + 1, area.width, 1));
        let description = if simulated {
            "simulated workload".to_owned()
        } else {
            sample_age(app)
        };
        frame.render_widget(
            Paragraph::new(description).style(style(if simulated {
                palette().warning
            } else {
                palette().muted
            })),
            bottom[0],
        );
        frame.render_widget(
            Paragraph::new(control_label(app))
                .style(style(palette().lavender))
                .right_aligned(),
            bottom[1],
        );
    }

    frame.render_widget(
        Block::default()
            .borders(Borders::BOTTOM)
            .border_style(style(palette().border)),
        area,
    );
}

pub(crate) fn connection_state(app: &App) -> (&'static str, Color) {
    match app.mode {
        Mode::Demo => ("Demo fixture", palette().warning),
        Mode::Snapshot => ("Saved snapshot", palette().muted),
        Mode::Live if !app.connected => ("Disconnected", palette().error),
        Mode::Live if app.stale() => ("Stale / clock skew", palette().warning),
        Mode::Live => ("Connected", palette().ice),
    }
}

pub(crate) fn control_label(app: &App) -> &'static str {
    if app.in_progress {
        "request pending"
    } else if app.retry_request.is_some() {
        "delivery unknown"
    } else if app.can_control() {
        "controls enabled"
    } else if app.allow_control {
        "controls unavailable"
    } else {
        "read only"
    }
}

pub(crate) fn sample_age(app: &App) -> String {
    if app.mode == Mode::Demo {
        return "fixed fixture values".into();
    }
    app.snapshot.as_ref().map_or("no sample".into(), |s| {
        if s.sampled_at_unix_ms > unix_ms().saturating_add(5_000) {
            "server clock ahead".into()
        } else {
            format!(
                "sample age {:.1}s",
                unix_ms().saturating_sub(s.sampled_at_unix_ms) as f64 / 1_000.0
            )
        }
    })
}

pub(crate) fn activity(app: &App) -> &'static str {
    if app.motion_active() {
        ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧"][app.animation_phase() as usize % 8]
    } else {
        "●"
    }
}

pub(crate) fn draw_logo(frame: &mut Frame, area: Rect) {
    // Polygon coordinates follow the frontend's GradientLogo.tsx mark.
    const SHAPES: [&[(f64, f64)]; 3] = [
        &[
            (15.3266, 0.0),
            (19.2641, 0.0),
            (11.9687, 14.0),
            (8.03125, 14.0),
        ],
        &[
            (11.9692, 0.0),
            (8.03164, 0.0),
            (0.736328, 14.0),
            (4.67383, 14.0),
            (8.03164, 7.55626),
            (8.03164, 14.0),
            (11.9691, 14.0),
        ],
        &[
            (15.3269, 0.0),
            (19.2644, 0.0),
            (19.2644, 14.0),
            (15.3269, 14.0),
        ],
    ];
    let pixel = |x: u16, y: u16| {
        let point = (
            (f64::from(x) + 0.5) * 20.0 / f64::from(area.width),
            (f64::from(y) + 0.5) * 14.0 / f64::from(area.height * 2),
        );
        let shape = SHAPES
            .iter()
            .enumerate()
            .rev()
            .find(|(_, polygon)| inside(point, polygon));
        match shape {
            None => palette().canvas,
            Some((layer, _)) => {
                let t = f64::from(x) / f64::from(area.width.max(1));
                let opacity = if layer == 0 { 0.4 } else { 1.0 };
                let blend = |a: f64, b: f64| (24.0 + ((a + (b - a) * t) - 24.0) * opacity) as u8;
                Color::Rgb(blend(125.0, 42.0), blend(85.0, 178.0), blend(236.0, 254.0))
            }
        }
    };
    let lines: Vec<Line> = (0..area.height)
        .map(|y| {
            Line::from(
                (0..area.width)
                    .map(|x| Span::styled("▀", style(pixel(x, y * 2)).bg(pixel(x, y * 2 + 1))))
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    frame.render_widget(Paragraph::new(lines), area);
}

pub(crate) fn inside((x, y): (f64, f64), polygon: &[(f64, f64)]) -> bool {
    let mut result = false;
    let mut previous = polygon.len() - 1;
    for current in 0..polygon.len() {
        let (xi, yi) = polygon[current];
        let (xj, yj) = polygon[previous];
        if ((yi > y) != (yj > y)) && x < (xj - xi) * (y - yi) / (yj - yi) + xi {
            result = !result;
        }
        previous = current;
    }
    result
}
