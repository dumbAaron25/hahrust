//! [`CacheEnv`] backed by the global [`crate::settings`] module.

use std::path::PathBuf;

use super::CacheEnv;
use crate::settings;

type ShutdownFn = Box<dyn Fn() -> bool + Send + Sync>;
type BlacklistFn = Box<dyn Fn(i64) -> Option<Vec<String>> + Send + Sync>;
type StatsFn = Box<dyn Fn(i64, i64) + Send + Sync>;

/// Reads settings from [`crate::settings`] and reports fatal errors through
/// [`crate::die_with_error`]. The parts that belong to modules not wired here
/// (client shutdown state, the server blacklist, stats) are passed in as closures.
pub struct SettingsEnv {
    pub is_shutting_down: ShutdownFn,
    pub get_blacklist: BlacklistFn,
    pub set_cache_stats: StatsFn,
}

impl CacheEnv for SettingsEnv {
    fn cache_dir(&self) -> PathBuf {
        settings::cache_dir()
    }
    fn temp_dir(&self) -> PathBuf {
        settings::temp_dir()
    }
    fn data_dir(&self) -> PathBuf {
        settings::data_dir()
    }
    fn is_rescan_cache(&self) -> bool {
        settings::is_rescan_cache()
    }
    fn is_verify_cache(&self) -> bool {
        settings::is_verify_cache()
    }
    fn is_skip_free_space_check(&self) -> bool {
        settings::is_skip_free_space_check()
    }
    fn disk_limit_bytes(&self) -> i64 {
        settings::disk_limit_bytes()
    }
    fn disk_min_remaining_bytes(&self) -> i64 {
        settings::disk_min_remaining_bytes()
    }
    fn file_system_block_size(&self) -> i64 {
        settings::file_system_block_size()
    }
    fn static_range_count(&self) -> usize {
        settings::static_range_count().max(0) as usize
    }
    fn is_static_range(&self, fileid: &str) -> bool {
        settings::is_static_range(fileid)
    }
    fn client_id(&self) -> i64 {
        settings::client_id() as i64
    }
    fn set_cache_stats(&self, cache_count: i64, cache_size_with_overhead: i64) {
        (self.set_cache_stats)(cache_count, cache_size_with_overhead)
    }
    fn get_blacklist(&self, deltatime: i64) -> Option<Vec<String>> {
        (self.get_blacklist)(deltatime)
    }
    fn is_shutting_down(&self) -> bool {
        (self.is_shutting_down)()
    }
    fn die_with_error(&self, message: &str) {
        crate::die_with_error(message)
    }
}
