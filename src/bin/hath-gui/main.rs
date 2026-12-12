//! The graphical Hentai@Home client: a port of the Java `hath.gui` package
//! (`HentaiAtHomeClientGUI` and its panes). Build with `--features gui`, or
//! `--features tray` for the system tray icon.
//!
//! Ported from the Java client 1.6.6 (build 181). Copyright 2008-2026 E-Hentai.org.
//!
//! This program is free software: you can redistribute it and/or modify it under the terms
//! of the GNU General Public License as published by the Free Software Foundation, either
//! version 3 of the License, or (at your option) any later version. See `LICENSE`.

#![cfg_attr(windows, windows_subsystem = "windows")]

mod bridge;
mod control_pane;
mod graph;
mod log_pane;
mod storage_unit;
#[cfg(feature = "tray")]
mod tray;

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use eframe::egui;
use hath::client::Client;
use hath::{out, settings, startup, stats};

use bridge::{Request, Shared};
use log_pane::{LogBuffer, LogListener};

const ICON16: &[u8] = include_bytes!("../../../assets/icon16.png");
const ICON32: &[u8] = include_bytes!("../../../assets/icon32.png");

/// Refresh Settings can be used once a minute.
const SETTING_REFRESH_INTERVAL: Duration = Duration::from_secs(60);

const SUSPEND_CHOICES: [(&str, i64); 7] = [
    ("Suspend for 5 Minutes", 5),
    ("Suspend for 15 Minutes", 15),
    ("Suspend for 30 Minutes", 30),
    ("Suspend for 1 Hour", 60),
    ("Suspend for 2 Hours", 120),
    ("Suspend for 4 Hours", 240),
    ("Suspend for 8 Hours", 480),
];

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    out::init();

    // starting hidden only makes sense when the tray icon can bring the window back
    let silent =
        cfg!(feature = "tray") && args.iter().any(|a| a.eq_ignore_ascii_case("--silentstart"));

    let mut viewport = egui::ViewportBuilder::default()
        .with_title(format!(
            "Hentai@Home {} (Build {})",
            settings::CLIENT_VERSION,
            settings::CLIENT_BUILD
        ))
        .with_inner_size([1000.0, 550.0])
        .with_min_inner_size([700.0, 350.0]);
    if let Ok(icon) = eframe::icon_data::from_png_bytes(ICON32) {
        viewport = viewport.with_icon(icon);
    }
    let options = eframe::NativeOptions {
        viewport,
        ..Default::default()
    };

    let result = eframe::run_native(
        "hath-gui",
        options,
        Box::new(move |cc| Ok(Box::new(App::new(cc, args, silent)))),
    );
    if let Err(e) = result {
        out::error(&format!("Could not open the Hentai@Home window: {e}"));
        out::flush_logs();
        std::process::exit(-1);
    }
    std::process::exit(0);
}

/// A message box waiting to be answered.
enum Dialog {
    Query {
        text: String,
        input: String,
        reply: std::sync::mpsc::Sender<Option<String>>,
    },
    Warning {
        title: String,
        text: String,
    },
    Error {
        reason: String,
        done: std::sync::mpsc::Sender<()>,
    },
}

struct App {
    shared: Arc<Shared>,
    log: Arc<LogBuffer>,
    #[cfg(feature = "tray")]
    _tray: Option<tray::Tray>,
    has_tray: bool,
    hide_on_start: bool,
    hidden: bool,
    tray_first_minimize: bool,
    shutting_down: bool,
    dialogs: VecDeque<Dialog>,
    last_setting_refresh: Instant,
}

impl App {
    fn new(cc: &eframe::CreationContext<'_>, args: Vec<String>, silent: bool) -> Self {
        let shared = Arc::new(Shared::new(cc.egui_ctx.clone()));
        stats::set_program_status("Stopped");

        let log = Arc::new(LogBuffer::default());
        log.add_text(&format!(
            "Hentai@Home GUI {} initializing...",
            settings::CLIENT_VERSION
        ));
        log.add_text("The client will automatically start up momentarily...");
        out::add_out_listener(Arc::new(LogListener {
            buffer: Arc::clone(&log),
            ctx: cc.egui_ctx.clone(),
        }));

        #[cfg(feature = "tray")]
        let tray = tray::create(&shared, ICON16);
        #[cfg(feature = "tray")]
        let has_tray = tray.is_some();
        #[cfg(not(feature = "tray"))]
        let has_tray = {
            let _ = ICON16;
            false
        };

        start_client(Arc::clone(&shared), args, silent && has_tray);

        App {
            shared,
            log,
            #[cfg(feature = "tray")]
            _tray: tray,
            has_tray,
            hide_on_start: silent && has_tray,
            hidden: false,
            tray_first_minimize: true,
            shutting_down: false,
            dialogs: VecDeque::new(),
            last_setting_refresh: Instant::now(),
        }
    }

    fn client(&self) -> Option<Arc<Client>> {
        self.shared.client.get().cloned()
    }

    fn show_window(&mut self, ctx: &egui::Context) {
        if self.hidden {
            self.hidden = false;
            ctx.send_viewport_cmd(egui::ViewportCommand::Visible(true));
        }
        ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(false));
        ctx.send_viewport_cmd(egui::ViewportCommand::Focus);
    }

    fn hide_window(&mut self, ctx: &egui::Context) {
        self.hidden = true;
        ctx.send_viewport_cmd(egui::ViewportCommand::Visible(false));
    }

    /// "Shutdown H@H": shuts the client down cleanly, which ends the process.
    fn shutdown(&mut self) {
        match self.client() {
            Some(client) => {
                if !self.shutting_down {
                    self.shutting_down = true;
                    self.shared.spawn(async move { client.shutdown().await });
                }
            }
            None => {
                out::flush_logs();
                std::process::exit(0);
            }
        }
    }

    fn refresh_settings(&mut self) {
        let Some(client) = self.client() else { return };
        self.last_setting_refresh = Instant::now();
        self.shared.spawn(async move {
            client.server_handler().refresh_server_settings().await;
        });
    }

    fn suspend(&self, minutes: i64) {
        let Some(client) = self.client() else {
            out::error("The client is not started, cannot suspend.");
            return;
        };
        let shared = Arc::clone(&self.shared);
        self.shared.spawn(async move {
            if client.suspend_master_thread(minutes * 60).await {
                shared.set_suspended(true);
            } else {
                out::error("Failed to suspend");
            }
        });
    }

    fn resume(&self) {
        let Some(client) = self.client() else {
            out::error("The client is not started, cannot resume.");
            return;
        };
        let shared = Arc::clone(&self.shared);
        self.shared.spawn(async move {
            if client.resume_master_thread().await {
                shared.set_suspended(false);
            } else {
                out::error("Failed to resume");
            }
        });
    }

    fn menu_bar(&mut self, ui: &mut egui::Ui) {
        egui::MenuBar::new().ui(ui, |ui| {
            ui.menu_button("Program", |ui| {
                let can_refresh = self.client().is_some()
                    && self.last_setting_refresh.elapsed() >= SETTING_REFRESH_INTERVAL;
                if ui
                    .add_enabled(can_refresh, egui::Button::new("Refresh Settings"))
                    .clicked()
                {
                    self.refresh_settings();
                }
                ui.separator();
                if ui.button("Shutdown H@H").clicked() {
                    self.shutdown();
                }
            });

            ui.menu_button("Suspend", |ui| {
                let resume = self.shared.resume_enabled.load(Ordering::SeqCst);
                let suspend = self.shared.suspend_enabled.load(Ordering::SeqCst);
                if ui
                    .add_enabled(resume, egui::Button::new("Resume"))
                    .clicked()
                {
                    self.resume();
                }
                ui.separator();
                for (label, minutes) in SUSPEND_CHOICES {
                    if ui.add_enabled(suspend, egui::Button::new(label)).clicked() {
                        self.suspend(minutes);
                    }
                }
            });
        });
    }

    fn dialog(&mut self, ctx: &egui::Context) {
        let Some(dialog) = self.dialogs.front_mut() else {
            return;
        };

        let mut close = false;
        egui::Modal::new(egui::Id::unique("hath_dialog")).show(ctx, |ui| {
            ui.set_max_width(480.0);
            match dialog {
                Dialog::Query { text, input, reply } => {
                    ui.heading("Hentai@Home needs some input...");
                    ui.add_space(6.0);
                    ui.label(text.as_str());
                    let r = ui.text_edit_singleline(input);
                    r.request_focus();
                    let enter = r.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
                    ui.add_space(6.0);
                    ui.horizontal(|ui| {
                        if (ui.button("OK").clicked() || enter) && !input.is_empty() {
                            let _ = reply.send(Some(std::mem::take(input)));
                            close = true;
                        }
                        if ui.button("Cancel").clicked() {
                            let _ = reply.send(None);
                            close = true;
                        }
                    });
                }
                Dialog::Warning { title, text } => {
                    ui.heading(title.as_str());
                    ui.add_space(6.0);
                    ui.label(text.as_str());
                    ui.add_space(6.0);
                    close = ui.button("OK").clicked();
                }
                Dialog::Error { reason, done } => {
                    ui.heading("Hentai@Home has encountered an error");
                    ui.add_space(6.0);
                    ui.label(format!(
                        "{reason}\n\nFor more information, look in the log files found in the data directory."
                    ));
                    ui.add_space(6.0);
                    if ui.button("OK").clicked() {
                        let _ = done.send(());
                        close = true;
                    }
                }
            }
        });

        if close {
            self.dialogs.pop_front();
        }
    }
}

impl eframe::App for App {
    /// Also runs while the window is hidden, so the tray icon and the client can bring it back.
    fn logic(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        if self.hide_on_start {
            self.hide_on_start = false;
            self.hide_window(ctx);
        }

        for r in self.shared.take_requests() {
            match r {
                Request::Query { text, reply } => {
                    self.dialogs.push_back(Dialog::Query {
                        text,
                        input: String::new(),
                        reply,
                    });
                    self.show_window(ctx);
                }
                Request::Warning { title, text } => {
                    self.dialogs.push_back(Dialog::Warning { title, text });
                    self.show_window(ctx);
                }
                Request::Error { reason, done } => {
                    self.dialogs.push_back(Dialog::Error { reason, done });
                    self.show_window(ctx);
                }
                Request::ShowWindow => self.show_window(ctx),
                Request::Shutdown => self.shutdown(),
            }
        }

        // the suspension ran out
        if !stats::is_client_suspended() && self.shared.resume_enabled.load(Ordering::SeqCst) {
            self.shared.set_suspended(false);
        }

        if ctx.input(|i| i.viewport().close_requested()) {
            if self.has_tray && !self.hidden && !self.shutting_down {
                ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
                self.hide_window(ctx);
                if self.tray_first_minimize {
                    self.tray_first_minimize = false;
                    out::info(
                        "Hentai@Home is still running. Click the tray icon when you wish to show the Hentai@Home Client.",
                    );
                }
            } else if self.client().is_some() {
                // the client exits the process once it has shut down cleanly
                ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
                self.shutdown();
            }
        }

        ctx.request_repaint_after(Duration::from_millis(500));
    }

    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let ctx = ui.ctx().clone();

        egui::Panel::top("menu").show(ui, |ui| self.menu_bar(ui));
        egui::Panel::top("control")
            .exact_size(control_pane::HEIGHT)
            .show(ui, control_pane::show);
        egui::CentralPanel::default().show(ui, |ui| log_pane::show(ui, &self.log));

        self.dialog(&ctx);
    }
}

/// Starts the client on its own runtime thread after a short delay, as the Java GUI did
/// (a minute when started silently, to let the system finish booting).
fn start_client(shared: Arc<Shared>, args: Vec<String>, silent: bool) {
    let spawned = std::thread::Builder::new()
        .name("client".into())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    out::error(&format!("Failed to start the async runtime: {e}"));
                    return;
                }
            };
            let _ = shared.runtime.set(rt.handle().clone());

            std::thread::sleep(Duration::from_secs(if silent { 60 } else { 2 }));

            settings::set_active_gui(shared.clone());
            settings::set_input_query_handler(shared.clone());
            stats::track_bytes_sent_history();

            if let Err(code) = startup::prepare(&args, &*shared) {
                out::flush_logs();
                std::process::exit(code);
            }

            let client = match Client::new() {
                Ok(c) => c,
                Err(e) => {
                    out::error(&format!("Failed to initialize the client: {e}"));
                    hath::settings::HathGui::notify_error(&*shared, &e.to_string());
                    out::flush_logs();
                    std::process::exit(-1);
                }
            };
            let _ = shared.client.set(Arc::clone(&client));
            shared.set_suspended(false);
            shared.ctx.request_repaint();

            rt.block_on(client.run());
        });

    if let Err(e) = spawned {
        out::error(&format!("Failed to start the client thread: {e}"));
    }
}
