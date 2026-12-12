//! What the client threads and the window share: requests for message boxes and input,
//! the client once it is created, and the menu state. Port of `InputQueryHandlerGUI` and
//! the `HathGUI` part of `HentaiAtHomeClientGUI`.

use std::collections::VecDeque;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, OnceLock};

use eframe::egui;
use hath::client::Client;
use hath::out;
use hath::settings::{HathGui, InputQueryHandler};

pub enum Request {
    /// Ask for a line of input; `None` is sent back on cancel.
    Query {
        text: String,
        reply: mpsc::Sender<Option<String>>,
    },
    Warning {
        title: String,
        text: String,
    },
    /// `done` is signalled once the message is dismissed.
    Error {
        reason: String,
        done: mpsc::Sender<()>,
    },
    ShowWindow,
    Shutdown,
}

pub struct Shared {
    pub ctx: egui::Context,
    pub runtime: OnceLock<tokio::runtime::Handle>,
    pub client: OnceLock<Arc<Client>>,
    requests: Mutex<VecDeque<Request>>,
    pub suspend_enabled: AtomicBool,
    pub resume_enabled: AtomicBool,
}

impl Shared {
    pub fn new(ctx: egui::Context) -> Self {
        Shared {
            ctx,
            runtime: OnceLock::new(),
            client: OnceLock::new(),
            requests: Mutex::new(VecDeque::new()),
            suspend_enabled: AtomicBool::new(false),
            resume_enabled: AtomicBool::new(false),
        }
    }

    /// Queues a request for the window and wakes it, even when it is hidden.
    pub fn push(&self, r: Request) {
        self.requests
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_back(r);
        self.ctx.request_repaint();
    }

    pub fn take_requests(&self) -> Vec<Request> {
        self.requests
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
            .collect()
    }

    /// Runs `f` on the client's runtime, if the client has been started.
    pub fn spawn<F: Future<Output = ()> + Send + 'static>(&self, f: F) -> bool {
        match self.runtime.get() {
            Some(rt) => {
                rt.spawn(f);
                true
            }
            None => false,
        }
    }

    pub fn set_suspended(&self, suspended: bool) {
        self.suspend_enabled.store(!suspended, Ordering::SeqCst);
        self.resume_enabled.store(suspended, Ordering::SeqCst);
    }
}

impl HathGui for Shared {
    fn notify_warning(&self, title: &str, text: &str) {
        self.push(Request::Warning {
            title: title.to_string(),
            text: text.to_string(),
        });
    }

    fn notify_error(&self, reason: &str) {
        let (done, wait) = mpsc::channel();
        self.push(Request::Error {
            reason: reason.to_string(),
            done,
        });
        let _ = wait.recv();
    }
}

impl InputQueryHandler for Shared {
    fn query_string(&self, query: &str) -> Option<String> {
        loop {
            let (reply, answer) = mpsc::channel();
            self.push(Request::Query {
                text: query.to_string(),
                reply,
            });
            match answer.recv().ok().flatten() {
                Some(s) if s.is_empty() => continue,
                Some(s) => return Some(s),
                None => {
                    // as in Java, cancelling the input ends the program
                    print!("Interrupted");
                    out::flush_logs();
                    std::process::exit(0);
                }
            }
        }
    }
}
