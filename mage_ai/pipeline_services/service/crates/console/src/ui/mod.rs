use mage_service_core::protocol::{ControlCommand, PipelineSnapshot, StreamSnapshot};
use ratatui::{
    Frame,
    layout::{Alignment, Constraint, Layout, Margin, Rect},
    style::{Color, Modifier, Style},
    symbols,
    text::{Line, Span},
    widgets::{
        Axis, Block, BorderType, Borders, Cell, Chart, Clear, Dataset, GraphType, LineGauge, List,
        ListItem, ListState, Padding, Paragraph, Row, Table, TableState, Wrap,
    },
};

use crate::{App, Mode, clean, unix_ms};

mod header;
mod layout;
mod metrics;
mod pipelines;
mod runs;
mod streams;
mod theme;

use header::{activity, control_label, draw_header};
use layout::{draw_compact, draw_confirmation, draw_footer, draw_help, percentile95, status_style};
use metrics::{
    capacity, draw_charts, draw_metrics, fit_text, metric, number_text, series, short_number,
};
use pipelines::{draw_details, draw_rail};
use runs::{draw_recent_runs, draw_selected};
use streams::{
    draw_failure, draw_overview, draw_partitions, draw_stream_charts, draw_stream_health,
    draw_stream_metrics, total_lag,
};
pub use theme::*;

pub fn draw(frame: &mut Frame, app: &App) {
    let area = frame.area();
    frame.render_widget(
        Block::default().style(style(palette().text).bg(palette().canvas)),
        area,
    );
    if area.width < 60 || area.height < 18 {
        frame.render_widget(
            Paragraph::new("MageML / pipeline console\nResize to at least 60 x 18\nq quits")
                .block(panel(" Terminal size ")),
            area,
        );
        return;
    }
    let wide = area.width >= 110 && area.height >= 30;
    let content = area.inner(Margin::new(1, 0));
    let rows = Layout::vertical([
        Constraint::Length(if wide { 6 } else { 3 }),
        Constraint::Min(12),
        Constraint::Length(3),
    ])
    .split(content);
    draw_header(frame, rows[0], app, wide);
    if wide {
        let columns = Layout::horizontal([
            Constraint::Length(29),
            Constraint::Length(2),
            Constraint::Min(60),
        ])
        .split(rows[1]);
        draw_rail(frame, columns[0], app);
        draw_details(frame, columns[2], app);
    } else {
        draw_compact(frame, rows[1], app);
    }
    draw_footer(frame, rows[2], app);
    if app.help {
        draw_help(frame);
    }
    if app.pending.is_some() {
        draw_confirmation(frame, app);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::demo_snapshot;
    use ratatui::{Terminal, backend::TestBackend};

    fn render(app: &App, width: u16, height: u16) -> String {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        terminal.draw(|frame| draw(frame, app)).unwrap();
        let mut text = String::new();
        for y in 0..height {
            for x in 0..width {
                text.push_str(terminal.backend().buffer()[(x, y)].symbol());
            }
            text.push('\n');
        }
        text
    }

    #[test]
    fn renders_all_pipelines_and_labels_simulation() {
        let mut app = App::new(Mode::Demo, false);
        app.update(demo_snapshot()).unwrap();
        let output = render(&app, 132, 32);
        for expected in [
            "customer_features",
            "model_scores",
            "warehouse_export",
            "simulated workload",
            "p95",
            "read only",
        ] {
            assert!(output.contains(expected), "missing {expected}");
        }
    }

    #[test]
    fn model_rollouts_show_their_share_step_and_status() {
        let mut app = App::new(Mode::Demo, false);
        app.update(demo_snapshot()).unwrap();
        let output = render(&app, 160, 40);
        assert!(output.contains(" Model rollouts "), "{output}");
        let lines: Vec<&str> = output.lines().collect();
        let churn = lines
            .iter()
            .position(|l| l.contains("churn"))
            .expect("churn's row");
        assert!(lines[churn].contains("canary"), "{output}");
        let detail = lines[churn + 1];
        assert!(
            detail.contains("v4") && detail.contains("25%") && detail.contains("step 2/4"),
            "{output}"
        );
        let pricing = lines
            .iter()
            .position(|l| l.contains("pricing"))
            .expect("pricing's row");
        assert!(lines[pricing].contains("rolled back"), "{output}");
        assert!(
            lines[pricing + 1].contains("v8") && lines[pricing + 1].contains("error rate"),
            "{output}"
        );
        // A taller terminal keeps the session panel beside them.
        let tall = render(&app, 160, 52);
        assert!(
            tall.contains(" Model rollouts ") && tall.contains(" Session "),
            "{tall}"
        );
        assert!(tall.contains("step 2/4"), "{tall}");
        // A service without rollouts keeps the rail as it was.
        let mut plain = demo_snapshot();
        plain.models.clear();
        app.update(plain).unwrap();
        assert!(!render(&app, 160, 40).contains(" Model rollouts "));
    }

    #[test]
    fn overview_shows_unselected_pipeline_outcomes() {
        let mut app = App::new(Mode::Demo, false);
        app.update(demo_snapshot()).unwrap();
        let output = render(&app, 132, 32);
        assert!(output.contains("Service overview (4)"));
        let score_row = output
            .lines()
            .find(|line| line.contains("model_scores") && line.contains("962"))
            .expect("model score counters must be visible without selecting it");
        assert!(score_row.contains("running"));
        let export_row = output
            .lines()
            .find(|line| line.contains("warehouse_export") && line.contains("81"))
            .expect("export counters must be visible without selecting it");
        assert!(export_row.contains("paused"));
    }

    #[test]
    fn the_selected_pipeline_shows_its_monitors() {
        let mut app = App::new(Mode::Demo, false);
        let mut snapshot = demo_snapshot();
        snapshot.pipelines[0].monitors[0].result = "fail".into();
        snapshot.pipelines[0].monitors[0].detail =
            Some("drift tenure: fail; Jensen-Shannon divergence 0.4012".into());
        app.update(snapshot).unwrap();
        let output = render(&app, 160, 40);
        for expected in [
            " Monitors ",
            "1 of 1 failing",
            "customer_drift",
            "drift tenure: fail",
            "▮▮▮▮▮▮",
        ] {
            assert!(output.contains(expected), "missing {expected}:\n{output}");
        }
    }

    #[test]
    fn narrow_and_tiny_terminals_do_not_panic() {
        let mut app = App::new(Mode::Demo, false);
        app.update(demo_snapshot()).unwrap();
        for (width, height) in [(1, 1), (40, 10), (60, 18), (80, 24), (100, 24)] {
            render(&app, width, height);
        }
    }

    #[test]
    fn empty_metrics_remain_absent() {
        let mut app = App::new(Mode::Demo, false);
        let mut snapshot = demo_snapshot();
        snapshot.pipelines[0].latency_ms.clear();
        snapshot.pipelines[0].throughput.clear();
        app.update(snapshot).unwrap();
        let output = render(&app, 132, 32);
        assert!(output.contains("No samples"));
        assert!(output.contains("p95 n/a"));
    }

    #[test]
    fn percentile_uses_nearest_rank() {
        assert_eq!(percentile95(&[]), None);
        assert_eq!(percentile95(&(1..=100).collect::<Vec<_>>()), Some(95));
        assert_eq!(percentile95(&[40, 10, 20]), Some(40));
    }

    #[test]
    fn extreme_metrics_render_without_arithmetic_overflow() {
        let mut app = App::new(Mode::Snapshot, false);
        let mut snapshot = demo_snapshot();
        snapshot.pipelines[0].latency_ms = vec![0, u64::MAX / 2, u64::MAX];
        snapshot.pipelines[0].throughput = vec![u64::MAX, 0, u64::MAX / 2];
        app.update(snapshot).unwrap();
        let output = render(&app, 132, 32);
        assert!(output.contains(&u64::MAX.to_string()));
    }

    #[test]
    fn compact_status_survives_long_identifiers() {
        let mut app = App::new(Mode::Live, true);
        let mut snapshot = demo_snapshot();
        snapshot.service_id = "service_".repeat(30);
        snapshot.pipelines[0].id = "pipeline_".repeat(28);
        snapshot.pipelines[0].status = "paused".into();
        snapshot.sampled_at_unix_ms = 0;
        app.update(snapshot).unwrap();
        for (width, height) in [(60, 18), (80, 24)] {
            let output = render(&app, width, height);
            assert!(output.contains("Stale / clock skew"));
            assert!(output.contains("paused"));
            assert!(output.contains("controls unavailable"));
            assert!(output.contains('…'));
        }
    }

    #[test]
    fn large_counts_use_marked_approximations_in_narrow_cards() {
        let mut app = App::new(Mode::Snapshot, false);
        let mut snapshot = demo_snapshot();
        snapshot.pipelines[0].runs_succeeded = u64::MAX;
        snapshot.pipelines[0].runs_failed = u64::MAX;
        app.update(snapshot).unwrap();
        for (width, height) in [(60, 18), (80, 24), (132, 32)] {
            let output = render(&app, width, height);
            assert!(output.contains('≈'));
            if output.contains("1844674407") {
                assert!(output.contains(&u64::MAX.to_string()));
            }
        }
        assert_eq!(number_text(1284, 6), "1284");
        assert_eq!(number_text(u128::from(u64::MAX), 6), "≈2e19");
        assert_eq!(number_text(u128::MAX, 7), "≈3.4e38");
    }

    #[test]
    fn medium_layout_keeps_three_pipeline_entries_and_totals() {
        let mut app = App::new(Mode::Demo, false);
        app.update(demo_snapshot()).unwrap();
        for (width, height) in [(110, 30), (132, 32), (150, 44)] {
            let output = render(&app, width, height);
            let rail = output
                .lines()
                .map(|line| line.chars().take(30).collect::<String>())
                .collect::<Vec<_>>()
                .join("\n");
            for value in [
                "customer_features",
                "model_scores",
                "warehouse_export",
                "Lifetime failures",
            ] {
                assert!(
                    rail.contains(value),
                    "{width}x{height} rail missing {value}"
                );
            }
        }
    }

    #[test]
    fn compact_confirmation_preserves_submission_availability() {
        let mut app = App::new(Mode::Live, true);
        let mut snapshot = demo_snapshot();
        snapshot.pipelines[0].id = "p".repeat(256);
        app.update(snapshot).unwrap();
        app.handle_key(crossterm::event::KeyCode::Char('p'));
        let output = render(&app, 60, 18);
        assert!(output.contains("Enter submit · Esc dismiss"));
        assert!(output.contains("Expected config revision: 8"));
        app.disconnect("timeout");
        let output = render(&app, 60, 18);
        assert!(output.contains("Submission unavailable · Esc dismiss"));
    }

    #[test]
    fn compact_help_keeps_last_shortcut_and_pause_semantics() {
        let mut app = App::new(Mode::Demo, false);
        app.update(demo_snapshot()).unwrap();
        app.help = true;
        let output = render(&app, 60, 18);
        assert!(output.contains("r         Review retry"));
        assert!(output.contains("Active runs continue"));
        assert!(output.contains("? / Esc close"));
    }

    #[test]
    fn over_limit_activity_keeps_actual_count_with_bounded_gauge() {
        let mut app = App::new(Mode::Demo, false);
        let mut snapshot = demo_snapshot();
        snapshot.pipelines[0].in_flight = 9;
        snapshot.pipelines[0].max_in_flight = 2;
        app.update(snapshot).unwrap();
        assert_eq!(capacity(app.selected_pipeline().unwrap()), 1.0);
        assert!(render(&app, 132, 32).contains("9 / 2"));
        app.snapshot.as_mut().unwrap().pipelines[0].max_in_flight = 0;
        assert_eq!(capacity(app.selected_pipeline().unwrap()), 1.0);
    }
}
