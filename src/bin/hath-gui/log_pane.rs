//! Port of `HHLogPane`: the last lines of program output.

use std::collections::VecDeque;
use std::sync::Mutex;

use hath::out::OutListener;

/// Lines kept for display.
pub const LOG_LINE_COUNT: usize = 100;
/// Longer lines are cut, as the Java pane did at its widest.
const MAX_LINE_CHARS: usize = 500;

#[derive(Default)]
pub struct LogBuffer {
    lines: Mutex<VecDeque<String>>,
}

impl LogBuffer {
    pub fn add_text(&self, text: &str) {
        let line = match text.char_indices().nth(MAX_LINE_CHARS) {
            Some((cut, _)) => &text[..cut],
            None => text,
        };
        let mut lines = self.lines.lock().unwrap_or_else(|e| e.into_inner());
        if lines.len() == LOG_LINE_COUNT {
            lines.pop_front();
        }
        lines.push_back(line.to_string());
    }

    pub fn text(&self) -> String {
        let lines = self.lines.lock().unwrap_or_else(|e| e.into_inner());
        let mut s = String::with_capacity(lines.iter().map(|l| l.len() + 1).sum());
        for l in lines.iter() {
            s.push_str(l);
            s.push('\n');
        }
        s
    }
}

/// Feeds the console output into a [`LogBuffer`] and wakes the window.
pub struct LogListener {
    pub buffer: std::sync::Arc<LogBuffer>,
    pub ctx: eframe::egui::Context,
}

impl OutListener for LogListener {
    fn output_written(&self, entry: &str) {
        self.buffer.add_text(entry);
        self.ctx.request_repaint();
    }
}

pub fn show(ui: &mut eframe::egui::Ui, buffer: &LogBuffer) {
    use eframe::egui;
    egui::ScrollArea::both()
        .auto_shrink([false, false])
        .stick_to_bottom(true)
        .show(ui, |ui| {
            ui.add(
                egui::Label::new(egui::RichText::new(buffer.text()).monospace().size(11.0))
                    .wrap_mode(egui::TextWrapMode::Extend)
                    .selectable(true),
            );
        });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_the_last_hundred_lines() {
        let b = LogBuffer::default();
        for i in 0..150 {
            b.add_text(&format!("line {i}"));
        }
        let text = b.text();
        assert_eq!(text.lines().count(), LOG_LINE_COUNT);
        assert!(text.starts_with("line 50\n"));
        assert!(text.ends_with("line 149\n"));
    }

    #[test]
    fn cuts_long_lines() {
        let b = LogBuffer::default();
        b.add_text(&"é".repeat(MAX_LINE_CHARS + 10));
        assert_eq!(b.text().trim_end().chars().count(), MAX_LINE_CHARS);
    }
}
