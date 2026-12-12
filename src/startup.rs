//! The startup steps shared by the command-line and graphical clients, before the
//! [`Client`](crate::client::Client) is created (the first part of `HentaiAtHomeClient.run`).

use crate::settings::{self, InputQueryHandler};
use crate::{out, stats};

/// Parses `args`, creates the directories, starts the logs, prints the banner and loads or
/// asks for the client login. Returns the exit code when the client must not start.
pub fn prepare<S: AsRef<str>>(args: &[S], iqh: &dyn InputQueryHandler) -> Result<(), i32> {
    settings::parse_args(args);

    if settings::initialize_directories().is_err() {
        out::error(
            "Could not create program directories. Check file access permissions and free disk space.",
        );
        return Err(-1);
    }

    out::start_loggers();
    out::info(&format!(
        "Hentai@Home {} (Build {}) starting up\n",
        settings::CLIENT_VERSION,
        settings::CLIENT_BUILD
    ));
    out::info("Copyright (c) 2008-2026, E-Hentai.org - all rights reserved.");
    out::info(
        "This software comes with ABSOLUTELY NO WARRANTY. This is free software, and you are welcome to modify and redistribute it under the GPL v3 license.\n",
    );

    settings::load_client_login_from_file();

    if !settings::login_credentials_are_syntax_valid()
        && settings::prompt_for_id_and_key(iqh).is_err()
    {
        out::flush_logs();
        return Err(0);
    }

    stats::reset_stats();
    stats::set_program_status("Logging in to main server...");
    Ok(())
}
