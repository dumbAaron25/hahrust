//! Port of `HHControlPane`: the program stats and the bytes-sent graph.

use std::time::{SystemTime, UNIX_EPOCH};

use eframe::egui::{self, Align2, Color32, FontId, Pos2, Rect, Stroke, Vec2};
use hath::{settings, stats};

use crate::{graph, storage_unit};

pub const HEIGHT: f32 = 220.0;
const STAT_WIDTH: f32 = 380.0;

/// The rows of the stat pane, as (label, value) pairs: the first row has one pair,
/// the others two.
fn stat_rows() -> Vec<Vec<(&'static str, String)>> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let last_contact = stats::last_server_contact();
    let uptime = stats::uptime_secs() as i64;
    let sent_per_sec = stats::bytes_sent_per_sec();
    let rcvd_per_sec = stats::bytes_rcvd_per_sec();

    vec![
        vec![("Client Status:", stats::program_status())],
        vec![
            (
                "Uptime:",
                format!("{} hr {} min", uptime / 3600, uptime % 3600 / 60),
            ),
            (
                "Last Check-In:",
                if last_contact == 0 {
                    "Never".to_string()
                } else {
                    format!("{} sec ago", now - last_contact)
                },
            ),
        ],
        vec![
            ("Total Files Sent:", stats::files_sent().to_string()),
            ("Total Files Rcvd:", stats::files_rcvd().to_string()),
        ],
        vec![
            (
                "Total Bytes Sent:",
                storage_unit::format(stats::bytes_sent_total()),
            ),
            (
                "Total Bytes Rcvd:",
                storage_unit::format(stats::bytes_rcvd_total()),
            ),
        ],
        vec![
            (
                "Avg Bytes Sent:",
                format!("{}/s", storage_unit::format(sent_per_sec)),
            ),
            (
                "Avg Bytes Rcvd:",
                format!("{}/s", storage_unit::format(rcvd_per_sec)),
            ),
        ],
        vec![
            ("Cache Filecount:", stats::cache_count().to_string()),
            (
                "Used Cache Size:",
                storage_unit::format(stats::cache_size()),
            ),
        ],
        vec![
            (
                "Cache Utilization:",
                format!("{:.2}%", stats::cache_fill() * 100.0),
            ),
            (
                "Free Cache Size:",
                storage_unit::format(stats::cache_free()),
            ),
        ],
        vec![
            ("Static Ranges:", settings::static_range_count().to_string()),
            (
                "Connections:",
                format!(
                    "{} / {}",
                    stats::open_connections(),
                    settings::max_connections()
                ),
            ),
        ],
    ]
}

pub fn show(ui: &mut egui::Ui) {
    ui.horizontal_top(|ui| {
        ui.allocate_ui(Vec2::new(STAT_WIDTH, HEIGHT), |ui| {
            ui.set_min_size(Vec2::new(STAT_WIDTH, HEIGHT - 8.0));
            show_stats(ui);
        });
        show_graph(ui);
    });
}

fn show_stats(ui: &mut egui::Ui) {
    egui::Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(STAT_WIDTH - 16.0);
        ui.strong("Program Stats");
        ui.add_space(4.0);
        let small = |t: String| egui::RichText::new(t).size(11.0);
        egui::Grid::new("program_stats")
            .num_columns(4)
            .spacing([7.0, 6.0])
            .show(ui, |ui| {
                for row in stat_rows() {
                    for (label, value) in row {
                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            ui.label(small(label.to_string()));
                        });
                        ui.label(small(value));
                    }
                    ui.end_row();
                }
            });
    });
}

fn show_graph(ui: &mut egui::Ui) {
    let size = Vec2::new(ui.available_width(), HEIGHT - 8.0);
    let (rect, _) = ui.allocate_exact_size(size, egui::Sense::hover());
    let painter = ui.painter_at(rect);

    painter.rect_filled(rect, 0.0, Color32::BLACK);

    // five vertical bars, ten minutes apart
    for i in 1..=5 {
        let x = rect.left() + rect.width() * i as f32 / 6.0;
        painter.line_segment(
            [Pos2::new(x, rect.top()), Pos2::new(x, rect.bottom())],
            Stroke::new(1.0, Color32::GRAY),
        );
    }

    let history = stats::bytes_sent_history();
    let data = graph::compute(history.as_deref());
    let inner = Rect::from_min_max(rect.min + Vec2::new(1.0, 0.0), rect.max);
    let step = inner.width() / graph::POINTS as f32;
    let points: Vec<Pos2> = data
        .heights
        .iter()
        .enumerate()
        .map(|(i, h)| {
            Pos2::new(
                inner.left() + step * i as f32,
                inner.bottom() - inner.height() * h.clamp(0.0, 1.0),
            )
        })
        .collect();
    painter.add(egui::Shape::line(points, Stroke::new(2.0, Color32::GREEN)));

    // speed markers
    for (frac, mult) in [(0.0, 1.0), (0.25, 0.75), (0.5, 0.5), (0.75, 0.25)] {
        let y = rect.top() + rect.height() * frac;
        painter.line_segment(
            [Pos2::new(rect.left(), y), Pos2::new(rect.right(), y)],
            Stroke::new(1.0, Color32::LIGHT_GRAY),
        );
        painter.text(
            Pos2::new(rect.left() + 7.0, y + 2.0),
            Align2::LEFT_TOP,
            format!("{} KB/s", (data.peak_kbps as f64 * mult) as i64),
            FontId::proportional(10.0),
            Color32::LIGHT_GRAY,
        );
    }
}
