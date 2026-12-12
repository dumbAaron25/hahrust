//! Cache management: port of `CacheHandler`, `HVFile`, `CachePruner` and
//! `FileValidator` from the Java client.
//!
//! The cache code talks to the rest of the client only through [`CacheEnv`], so it can
//! be tested on its own and wired to the global `settings` module and the client in one
//! adapter.

pub mod handler;
pub mod hvfile;
pub mod persist;
pub mod pruner;
pub mod settings_env;
pub mod validator;

use std::fmt;
use std::path::PathBuf;

pub use handler::CacheHandler;
pub use hvfile::HVFile;
pub use pruner::CachePruner;
pub use settings_env::SettingsEnv;
pub use validator::FileValidator;

/// Everything the cache needs from `Settings`, `Stats`, `ServerHandler` and
/// `HentaiAtHomeClient`.
pub trait CacheEnv: Send + Sync + 'static {
    // Settings
    fn cache_dir(&self) -> PathBuf;
    fn temp_dir(&self) -> PathBuf;
    fn data_dir(&self) -> PathBuf;
    fn is_rescan_cache(&self) -> bool;
    fn is_verify_cache(&self) -> bool;
    fn is_skip_free_space_check(&self) -> bool;
    fn disk_limit_bytes(&self) -> i64;
    fn disk_min_remaining_bytes(&self) -> i64;
    fn file_system_block_size(&self) -> i64;
    fn static_range_count(&self) -> usize;
    fn is_static_range(&self, fileid: &str) -> bool;
    fn client_id(&self) -> i64;

    // Stats
    fn set_cache_stats(&self, cache_count: i64, cache_size_with_overhead: i64);

    // ServerHandler
    /// Fileids blacklisted in the last `deltatime` seconds, or `None` on failure.
    fn get_blacklist(&self, deltatime: i64) -> Option<Vec<String>>;

    // HentaiAtHomeClient
    fn is_shutting_down(&self) -> bool;
    /// Fatal error while the client is running (the Java `dieWithError`).
    fn die_with_error(&self, message: &str);
}

#[derive(Debug)]
pub enum CacheError {
    /// The client began shutting down during startup.
    ShuttingDown,
    /// The client must stop. `fast_shutdown` mirrors `client.setFastShutdown()`.
    Fatal {
        message: String,
        fast_shutdown: bool,
    },
}

impl fmt::Display for CacheError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CacheError::ShuttingDown => f.write_str("client is shutting down"),
            CacheError::Fatal { message, .. } => f.write_str(message),
        }
    }
}

impl std::error::Error for CacheError {}

#[cfg(test)]
mod tests;
