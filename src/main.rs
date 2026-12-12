use clap::Parser;

use hath::client::Client;
use hath::out;
use hath::settings::{self, InputQueryHandlerCli};

/// Hentai@Home client.
///
/// Settings are given as --name=value (or --flag for true), as in the Java client,
/// e.g. --port=4444 --cache-dir=/srv/hath/cache --disable-logging.
#[derive(Parser)]
#[command(version = settings::CLIENT_VERSION, about)]
struct Cli {
    /// --name=value settings, passed to Settings::parse_args.
    #[arg(
        trailing_var_arg = true,
        allow_hyphen_values = true,
        value_name = "SETTINGS"
    )]
    settings: Vec<String>,
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    out::init();

    settings::parse_args(&cli.settings);

    if settings::initialize_directories().is_err() {
        out::error(
            "Could not create program directories. Check file access permissions and free disk space.",
        );
        std::process::exit(-1);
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
        && settings::prompt_for_id_and_key(&InputQueryHandlerCli).is_err()
    {
        out::flush_logs();
        std::process::exit(0);
    }

    hath::stats::reset_stats();
    hath::stats::set_program_status("Logging in to main server...");

    match Client::new() {
        Ok(client) => client.run().await,
        Err(e) => {
            out::error(&format!("Failed to initialize the client: {e}"));
            out::flush_logs();
            std::process::exit(-1);
        }
    }
}
