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

    if let Err(code) = hath::startup::prepare(&cli.settings, &InputQueryHandlerCli) {
        std::process::exit(code);
    }

    match Client::new() {
        Ok(client) => client.run().await,
        Err(e) => {
            out::error(&format!("Failed to initialize the client: {e}"));
            out::flush_logs();
            std::process::exit(-1);
        }
    }
}
