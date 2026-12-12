//! Port of `hath.base.CacheHandler`.
//!
//! Differences from the Java version:
//! * State is shared across threads with atomics and short-lived mutexes instead of
//!   unsynchronized fields, so `&self` methods can be called from any thread.
//! * The persistent LRU state uses the format in [`super::persist`]. Java's
//!   `pcache_*` files cannot be read; when found they are deleted and the cache is
//!   rebuilt by rescanning the cache directory, exactly as after a crash.
//! * Startup failures are returned as [`CacheError`] instead of exiting the process.

use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU16, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::persist::{self, PersistentState};
use super::{CacheEnv, CacheError, FileValidator, HVFile};
use crate::tools::{check_and_create_dir, list_sorted_files as list_sorted};

pub const LRU_CACHE_SIZE: usize = 1_048_576;
const DAY_MS: i64 = 86_400_000;
const WEEK_MS: i64 = 7 * DAY_MS;
const WANT_FREE: i64 = 104_857_600;

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// `File.lastModified()`: milliseconds since the epoch, 0 on error.
pub(crate) fn last_modified_ms(path: &Path) -> i64 {
    fs::metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn file_name(p: &Path) -> &str {
    p.file_name().and_then(|n| n.to_str()).unwrap_or("")
}

pub struct CacheHandler {
    env: Arc<dyn CacheEnv>,
    cache_dir: PathBuf,
    static_range_oldest: Mutex<HashMap<String, i64>>,
    lru_cache_table: Box<[AtomicU16]>,
    lru_clear_pointer: AtomicUsize,
    cache_count: AtomicI64,
    cache_size: AtomicI64,
    last_file_verification: Mutex<i64>,
    check_frequency: AtomicI32,
    cache_loaded: AtomicBool,
    prune_lock: Mutex<()>,
    /// Pause after each pruned file (normal, fast). Zero in tests.
    pub(crate) prune_delays: (Duration, Duration),
}

impl CacheHandler {
    pub fn new(env: Arc<dyn CacheEnv>) -> Result<CacheHandler, CacheError> {
        let cache_dir = env.cache_dir();
        let handler = CacheHandler {
            cache_dir,
            static_range_oldest: Mutex::new(HashMap::new()),
            lru_cache_table: (0..LRU_CACHE_SIZE).map(|_| AtomicU16::new(0)).collect(),
            lru_clear_pointer: AtomicUsize::new(0),
            cache_count: AtomicI64::new(0),
            cache_size: AtomicI64::new(0),
            last_file_verification: Mutex::new(0),
            check_frequency: AtomicI32::new(60),
            cache_loaded: AtomicBool::new(false),
            prune_lock: Mutex::new(()),
            prune_delays: (Duration::from_millis(1000), Duration::from_millis(100)),
            env,
        };
        handler.startup()?;
        Ok(handler)
    }

    fn startup(&self) -> Result<(), CacheError> {
        let env = &*self.env;
        self.delete_temp_orphans();

        let data_dir = env.data_dir();
        let mut fast_startup = false;

        if persist::has_legacy_java_files(&data_dir) {
            tracing::info!(
                "CacheHandler: Found persistent cache data from the Java client; it cannot be read and the cache will be rescanned"
            );
        } else if !env.is_rescan_cache() {
            tracing::info!("CacheHandler: Attempting to load persistent cache data...");
            if self.load_persistent_data(&data_dir) {
                tracing::info!("CacheHandler: Successfully loaded persistent cache data");
                fast_startup = true;
            } else {
                tracing::info!("CacheHandler: Persistent cache data is not available");
            }
        }

        // deleted right away, so a crash before the next clean shutdown forces a rescan
        persist::delete(&data_dir);

        if !fast_startup {
            tracing::info!("CacheHandler: Initializing the cache system...");

            // move any qualifying files left in the first-level cache directory to the second level.
            self.startup_cache_cleanup()?;

            if env.is_shutting_down() {
                return Err(CacheError::ShuttingDown);
            }

            // zero out everything in case of a partially failed persistent load
            self.lru_clear_pointer.store(0, Ordering::Relaxed);
            self.cache_count.store(0, Ordering::Relaxed);
            self.cache_size.store(0, Ordering::Relaxed);
            {
                let mut m = self.static_range_oldest.lock().unwrap();
                *m = HashMap::with_capacity(env.static_range_count() * 3 / 2);
            }
            for slot in self.lru_cache_table.iter() {
                slot.store(0, Ordering::Relaxed);
            }

            // scan the cache to calculate file count and size, and initialize the LRU table and
            // static range ages from the lastModified timestamps.
            self.startup_init_cache();
        }

        if !env.is_skip_free_space_check() {
            let free = fs4::available_space(&self.cache_dir).unwrap_or(0) as i64;
            let with_overhead = self.cache_size_with_overhead();
            const GIB: i64 = 1_073_741_824;

            if free < env.disk_limit_bytes() - with_overhead {
                // note: if the client ends up being starved on disk space with static ranges assigned, it will cause a major loss of trust.
                return Err(CacheError::Fatal {
                    message: format!(
                        "The storage device does not have enough space available for the set maximum cache size.\nThe maximum cache size is set to {} GiB, and the total disk space currently available for the cache is {} GiB.\nFree up space for H@H, or reduce the cache size from the H@H settings page:\nhttps://e-hentai.org/hentaiathome.php?cid={}",
                        env.disk_limit_bytes() / GIB,
                        (free + with_overhead) / GIB,
                        env.client_id()
                    ),
                    fast_shutdown: true,
                });
            }

            let total = fs4::total_space(&self.cache_dir).unwrap_or(0) as f64;
            if (free as f64) < total * 0.1 {
                tracing::info!(
                    "WARNING: The storage device used for the cache has less than 10% free space. This is fine for SSDs, but if this is a HDD, 10-15% free space is necessary to avoid file fragmentation issues."
                );
            }
        }

        if self.cache_count() < 1 && env.static_range_count() > 20 {
            // note: if the client is started with an empty cache and many static ranges assigned, it will cause a major loss of trust.
            return Err(CacheError::Fatal {
                message: format!(
                    "This client has static ranges assigned to it, but the cache is empty. Check file permissions and file system integrity.\nIf the cache has been deleted or is otherwise lost, you have to manually reset your static ranges from the H@H settings page.\nhttps://e-hentai.org/hentaiathome.php?cid={}",
                    env.client_id()
                ),
                fast_shutdown: true,
            });
        }

        self.cache_loaded.store(true, Ordering::Release);
        Ok(())
    }

    fn delete_temp_orphans(&self) {
        let Some(entries) = list_sorted(self.env.temp_dir()) else {
            return;
        };
        for tmpfile in entries {
            if tmpfile.is_file() {
                let name = file_name(&tmpfile);
                // some silly people might set the data and/or log dir to the same as the temp dir
                if !name.starts_with("log_")
                    && !name.starts_with("pcache_")
                    && name != "client_login"
                {
                    tracing::debug!(
                        "CacheHandler: Deleted orphaned temporary file {}",
                        tmpfile.display()
                    );
                    let _ = fs::remove_file(&tmpfile);
                }
            } else {
                tracing::warn!(
                    "CacheHandler: Found a non-file {} in the temp directory, won't delete.",
                    tmpfile.display()
                );
            }
        }
    }

    fn load_persistent_data(&self, data_dir: &Path) -> bool {
        match persist::load(data_dir, LRU_CACHE_SIZE) {
            Ok(state) => {
                tracing::debug!(
                    "CacheHandler: Loaded persistent cacheCount={} cacheSize={} lruClearPointer={} staticRanges={}",
                    state.cache_count,
                    state.cache_size,
                    state.lru_clear_pointer,
                    state.static_range_oldest.len()
                );
                self.cache_count
                    .store(state.cache_count as i64, Ordering::Relaxed);
                self.cache_size
                    .store(state.cache_size as i64, Ordering::Relaxed);
                self.lru_clear_pointer
                    .store(state.lru_clear_pointer as usize, Ordering::Relaxed);
                *self.static_range_oldest.lock().unwrap() = state.static_range_oldest;
                for (slot, v) in self.lru_cache_table.iter().zip(state.lru_table) {
                    slot.store(v, Ordering::Relaxed);
                }
                self.update_stats();
                true
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                tracing::debug!(
                    "CacheHandler: Missing {}, forcing rescan",
                    persist::STATE_FILE
                );
                false
            }
            Err(e) => {
                tracing::warn!(
                    "CacheHandler: Could not read {} ({e}), forcing rescan",
                    persist::STATE_FILE
                );
                false
            }
        }
    }

    fn save_persistent_data(&self) {
        if !self.cache_loaded.load(Ordering::Acquire) {
            return;
        }
        let state = PersistentState {
            cache_count: self.cache_count().max(0) as u64,
            cache_size: self.cache_size.load(Ordering::Relaxed).max(0) as u64,
            lru_clear_pointer: self.lru_clear_pointer.load(Ordering::Relaxed) as u32,
            static_range_oldest: self.static_range_oldest.lock().unwrap().clone(),
            lru_table: self
                .lru_cache_table
                .iter()
                .map(|v| v.load(Ordering::Relaxed))
                .collect(),
        };
        if let Err(e) = persist::save(&self.env.data_dir(), &state) {
            tracing::error!("CacheHandler: Failed to save persistent cache data: {e}");
        }
    }

    /// Saves the cache state for a fast startup next time. Call on clean shutdown.
    pub fn terminate_cache(&self) {
        self.save_persistent_data();
    }

    fn startup_cache_cleanup(&self) -> Result<(), CacheError> {
        let env = &*self.env;
        tracing::info!("CacheHandler: Cache cleanup pass..");

        let Some(l1dirs) = list_sorted(&self.cache_dir) else {
            return Err(CacheError::Fatal {
                message: format!(
                    "CacheHandler: Unable to access {}; check permissions and I/O errors.",
                    self.cache_dir.display()
                ),
                fast_shutdown: false,
            });
        };

        if l1dirs.len() > env.static_range_count() {
            tracing::warn!(
                "WARNING: There are {} directories in the cache directory, but the server has only assigned us {} static ranges.",
                l1dirs.len(),
                env.static_range_count()
            );
            tracing::warn!(
                "If this is NOT expected, please close H@H with Ctrl+C or Program -> Shutdown H@H before this timeout expires."
            );
            tracing::warn!("Waiting 30 seconds before proceeding with cache cleanup...");
            for _ in 0..30 {
                if env.is_shutting_down() {
                    break;
                }
                thread::sleep(Duration::from_secs(1));
            }
        }

        if env.is_shutting_down() {
            return Err(CacheError::ShuttingDown);
        }

        let mut checked = 0usize;
        let mut checked_pct = 0usize;

        for l1dir in &l1dirs {
            if !l1dir.is_dir() {
                let _ = fs::remove_file(l1dir);
                continue;
            }

            let Some(l2dirs) = list_sorted(l1dir) else {
                tracing::warn!(
                    "CacheHandler: Unable to access {}; check permissions and I/O errors.",
                    l1dir.display()
                );
                continue;
            };

            if l2dirs.is_empty() {
                let _ = fs::remove_dir(l1dir);
                continue;
            }

            for l2 in l2dirs {
                if l2.is_dir() {
                    continue;
                }

                // file in the level 1 directory - move it to its proper location
                match HVFile::from_file(&l2, None) {
                    None => {
                        tracing::debug!(
                            "CacheHandler: The file {} was not recognized.",
                            l2.display()
                        );
                        let _ = fs::remove_file(&l2);
                    }
                    Some(hv) if !env.is_static_range(&hv.fileid()) => {
                        tracing::debug!(
                            "CacheHandler: The file {} was not in an active static range.",
                            l2.display()
                        );
                        let _ = fs::remove_file(&l2);
                    }
                    Some(hv) => {
                        self.move_file_to_cache_dir(&l2, &hv);
                        tracing::debug!(
                            "CacheHandler: Relocated file {} to {}",
                            hv.fileid(),
                            hv.local_path(&self.cache_dir).display()
                        );
                    }
                }
            }

            checked += 1;
            if l1dirs.len() > 9 && checked * 100 / l1dirs.len() >= checked_pct + 10 {
                checked_pct += 10;
                tracing::info!("CacheHandler: Cleanup pass at {checked_pct}%");
            }
        }

        tracing::info!("CacheHandler: Finished scanning {checked} cache subdirectories");
        Ok(())
    }

    fn startup_init_cache(&self) {
        let env = &*self.env;
        let mut validator = None;
        let print_freq: i64;

        if env.is_verify_cache() {
            tracing::info!(
                "CacheHandler: Loading cache with full file verification. Depending on the size of your cache, this can take a long time."
            );
            validator = Some(FileValidator::new());
            print_freq = 1000;
        } else {
            tracing::info!("CacheHandler: Loading cache...");
            print_freq = 10000;
        }

        let recently_accessed_cutoff = now_ms() - WEEK_MS;
        let mut found_static_ranges = 0usize;

        for l1dir in list_sorted(&self.cache_dir).unwrap_or_default() {
            if !l1dir.is_dir() {
                continue;
            }
            // problems at level 1 were already reported in startup_cache_cleanup
            let Some(l2dirs) = list_sorted(&l1dir) else {
                continue;
            };

            for l2dir in l2dirs {
                if !l2dir.is_dir() {
                    continue;
                }

                let Some(files) = list_sorted(&l2dir) else {
                    tracing::warn!(
                        "CacheHandler: Unable to access {}; check permissions and I/O errors.",
                        l2dir.display()
                    );
                    continue;
                };

                let mut files_in_dir = files.len() as i64;
                if files_in_dir == 0 {
                    let _ = fs::remove_dir(&l2dir);
                    continue;
                }

                let mut oldest_last_modified = now_ms();

                for cfile in files {
                    if !cfile.is_file() {
                        continue;
                    }

                    match HVFile::from_file(&cfile, validator.as_mut()) {
                        None => {
                            tracing::debug!(
                                "CacheHandler: The file {} was corrupt.",
                                cfile.display()
                            );
                            let _ = fs::remove_file(&cfile);
                            files_in_dir -= 1;
                        }
                        Some(hv) if !env.is_static_range(&hv.fileid()) => {
                            tracing::debug!(
                                "CacheHandler: The file {} was not in an active static range.",
                                cfile.display()
                            );
                            let _ = fs::remove_file(&cfile);
                            files_in_dir -= 1;
                        }
                        Some(hv) => {
                            self.add_file_to_active_cache(&hv);
                            let lm = last_modified_ms(&cfile);
                            if lm > recently_accessed_cutoff {
                                // mark as recently accessed in the LRU table without touching the file
                                self.mark_recently_accessed_inner(&hv, true);
                            }
                            oldest_last_modified = oldest_last_modified.min(lm);

                            let count = self.cache_count();
                            if count % print_freq == 0 {
                                tracing::info!("CacheHandler: Loaded {count} files so far...");
                            }
                        }
                    }
                }

                if files_in_dir < 1 {
                    let _ = fs::remove_dir(&l2dir);
                } else {
                    let static_range = format!("{}{}", file_name(&l1dir), file_name(&l2dir));
                    self.static_range_oldest
                        .lock()
                        .unwrap()
                        .insert(static_range, oldest_last_modified);
                    found_static_ranges += 1;
                    if found_static_ranges.is_multiple_of(100) {
                        tracing::info!(
                            "CacheHandler: Found {found_static_ranges} static ranges with files so far..."
                        );
                    }
                }
            }
        }

        tracing::info!(
            "CacheHandler: Finished initializing the cache ({} files, {} apparent bytes, {} estimated bytes on disk)",
            self.cache_count(),
            self.cache_size.load(Ordering::Relaxed),
            self.cache_size_with_overhead()
        );
        tracing::info!(
            "CacheHandler: Found a total of {found_static_ranges} static ranges with files"
        );
        self.update_stats();
    }

    pub(crate) fn env(&self) -> &dyn CacheEnv {
        &*self.env
    }

    pub(crate) fn check_frequency(&self) -> i32 {
        self.check_frequency.load(Ordering::Relaxed)
    }

    fn set_check_frequency(&self, f: i32) {
        self.check_frequency.store(f, Ordering::Relaxed);
    }

    /// Cache size plus an estimated half block of filesystem slack per file.
    pub fn cache_size_with_overhead(&self) -> i64 {
        self.cache_size.load(Ordering::Relaxed)
            + self.cache_count() * self.env.file_system_block_size() / 2
    }

    pub fn cache_count(&self) -> i64 {
        self.cache_count.load(Ordering::Relaxed)
    }

    pub fn cache_dir(&self) -> &Path {
        &self.cache_dir
    }

    /// Path of `hv` inside this cache.
    pub fn local_path(&self, hv: &HVFile) -> PathBuf {
        hv.local_path(&self.cache_dir)
    }

    pub fn check_and_prune_cache(&self) {
        let _guard = self.prune_lock.lock().unwrap();
        let env = &*self.env;
        let cache_limit = env.disk_limit_bytes();
        let with_overhead = self.cache_size_with_overhead();
        let mut bytes_to_free = 0;
        let mut fast_delete = false;

        if with_overhead > cache_limit {
            bytes_to_free = WANT_FREE + with_overhead - cache_limit;
            fast_delete = true;
        } else if cache_limit - with_overhead < WANT_FREE {
            bytes_to_free = WANT_FREE - (cache_limit - with_overhead);
        }

        tracing::debug!(
            "CacheHandler: Checked cache space (cacheSize={}, cacheSizeWithOverhead={} cacheLimit={}, cacheFree={})",
            self.cache_size.load(Ordering::Relaxed),
            with_overhead,
            cache_limit,
            cache_limit - with_overhead
        );

        if bytes_to_free > 0 && self.cache_count() > 0 && env.static_range_count() > 0 {
            let nowtime = now_ms();
            let (prune_range, oldest_range_age) = {
                let m = self.static_range_oldest.lock().unwrap();
                let mut best: Option<(&String, i64)> = None;
                for (r, &age) in m.iter() {
                    if age < best.map_or(nowtime, |b| b.1) {
                        best = Some((r, age));
                    }
                }
                match best {
                    Some((r, a)) => (r.clone(), a),
                    None => {
                        tracing::warn!(
                            "CacheHandler: Failed to find aged static range to prune (oldestRangeAge={nowtime})"
                        );
                        return;
                    }
                }
            };

            let range_dir = self
                .cache_dir
                .join(&prune_range[0..2])
                .join(&prune_range[2..4]);
            let age_window = if oldest_range_age < nowtime - 180 * DAY_MS {
                // oldest file is more than six months old, prune files up to 30 days newer
                30 * DAY_MS
            } else if oldest_range_age < nowtime - 90 * DAY_MS {
                7 * DAY_MS
            } else if oldest_range_age < nowtime - 30 * DAY_MS {
                3 * DAY_MS
            } else {
                DAY_MS
            };
            let prune_cutoff = oldest_range_age + age_window;

            tracing::debug!(
                "CacheHandler: Trying to free {bytes_to_free} bytes, currently scanning range {prune_range}"
            );

            if !range_dir.is_dir() {
                // remove it, or we will loop forever trying to access this directory
                self.static_range_oldest
                    .lock()
                    .unwrap()
                    .remove(&prune_range);
                tracing::warn!(
                    "CacheHandler: Removed age cache for missing static range directory {}",
                    range_dir.display()
                );
            } else {
                let files: Vec<PathBuf> = fs::read_dir(&range_dir)
                    .map(|rd| rd.filter_map(|e| e.ok().map(|e| e.path())).collect())
                    .unwrap_or_default();
                let mut oldest_last_modified = nowtime;
                let mut filecount = files.len() as i64;

                if filecount > 0 {
                    tracing::debug!(
                        "CacheHandler: Examining {filecount} files with lruLastModifiedPruneCutoff={prune_cutoff}"
                    );

                    for file in files {
                        // this can take a while, so check for shutdown between each file
                        if env.is_shutting_down() {
                            return;
                        }

                        let lm = last_modified_ms(&file);
                        if lm < prune_cutoff {
                            match HVFile::from_fileid(file_name(&file)) {
                                None => {
                                    tracing::warn!(
                                        "CacheHandler: Removed invalid file {}",
                                        file.display()
                                    );
                                    let _ = fs::remove_file(&file);
                                }
                                Some(hv) => {
                                    self.delete_file_from_cache(&hv);
                                    filecount -= 1;
                                    tracing::debug!(
                                        "CacheHandler: Pruned file {} with lastModified={lm} size={}, new cacheCount={}",
                                        hv.fileid(),
                                        hv.size(),
                                        self.cache_count()
                                    );
                                    let d = if fast_delete {
                                        self.prune_delays.1
                                    } else {
                                        self.prune_delays.0
                                    };
                                    if !d.is_zero() {
                                        thread::sleep(d);
                                    }
                                }
                            }
                        } else {
                            oldest_last_modified = oldest_last_modified.min(lm);
                        }
                    }
                }

                let mut m = self.static_range_oldest.lock().unwrap();
                if filecount > 0 {
                    // the oldest file may have been accessed since its record was taken; either way the
                    // fresh value usually knocks this range back from the front of the queue
                    m.insert(prune_range.clone(), oldest_last_modified);
                    tracing::debug!(
                        "CacheHandler: Updated age cache for static range {prune_range}, new oldestLastModified={oldest_last_modified}"
                    );
                } else {
                    // all files have been removed from this static range
                    let _ = fs::remove_dir(&range_dir);
                    m.remove(&prune_range);
                    tracing::debug!(
                        "CacheHandler: Removed age cache for empty static range directory {prune_range}"
                    );
                }
            }

            self.set_check_frequency(0);
        } else if cache_limit - with_overhead > WANT_FREE * 10 {
            self.set_check_frequency(600);
        } else if cache_limit - with_overhead > WANT_FREE {
            self.set_check_frequency(60);
        } else {
            self.set_check_frequency(10);
        }
    }

    pub fn has_free_disk_space(&self) -> bool {
        if self.env.is_skip_free_space_check() {
            return true;
        }
        let free = fs4::available_space(&self.cache_dir).unwrap_or(0) as i64;
        if free < self.env.disk_min_remaining_bytes().max(WANT_FREE) {
            tracing::warn!(
                "CacheHandler: Minimum free disk space limit reached ({free} bytes free on device)"
            );
            return false;
        }
        tracing::debug!("CacheHandler: Disk space constraints met ({free} bytes free on device)");
        true
    }

    pub fn process_blacklist(&self, deltatime: i64) {
        tracing::info!("CacheHandler: Retrieving list of blacklisted files...");
        let Some(blacklisted) = self.env.get_blacklist(deltatime) else {
            tracing::warn!(
                "CacheHandler: Failed to retrieve file blacklist, will try again later."
            );
            return;
        };

        tracing::info!("CacheHandler: Looking for and deleting blacklisted files...");
        let mut counter = 0;
        for fileid in blacklisted {
            if let Some(hv) = HVFile::from_fileid(&fileid)
                && hv.local_path(&self.cache_dir).exists()
            {
                self.delete_file_from_cache(&hv);
                tracing::debug!("CacheHandler: Removed blacklisted file {fileid}");
                counter += 1;
            }
        }
        tracing::info!("CacheHandler: {counter} blacklisted files were removed.");
    }

    fn update_stats(&self) {
        self.env
            .set_cache_stats(self.cache_count(), self.cache_size_with_overhead());
    }

    /// Adds a downloaded file to the cache. Assumes `temp_file` has already been validated.
    pub fn import_file_to_cache(&self, temp_file: &Path, hv: &HVFile) -> bool {
        if !self.move_file_to_cache_dir(temp_file, hv) {
            return false;
        }
        self.add_file_to_active_cache(hv);
        self.mark_recently_accessed_inner(hv, true);

        let range = hv.static_range().to_string();
        let mut m = self.static_range_oldest.lock().unwrap();
        if let std::collections::hash_map::Entry::Vacant(e) = m.entry(range) {
            tracing::debug!(
                "CacheHandler: Created staticRangeOldest entry for {}",
                e.key()
            );
            e.insert(now_ms());
        }
        true
    }

    pub fn delete_file_from_cache(&self, hv: &HVFile) {
        let file = hv.local_path(&self.cache_dir);
        if !file.exists() {
            return;
        }
        match fs::remove_file(&file) {
            Ok(()) => {
                self.cache_count.fetch_sub(1, Ordering::Relaxed);
                self.cache_size
                    .fetch_sub(hv.size() as i64, Ordering::Relaxed);
                self.update_stats();
            }
            Err(e) => {
                tracing::error!("CacheHandler: Failed to delete cache file");
                self.env.die_with_error(&format!(
                    "CacheHandler: Failed to delete cache file {}: {e}",
                    file.display()
                ));
            }
        }
    }

    /// Moves `file` into its place in the cache. `add_file_to_active_cache` must be
    /// called afterwards to count it.
    fn move_file_to_cache_dir(&self, file: &Path, hv: &HVFile) -> bool {
        let to = hv.local_path(&self.cache_dir);
        let result = (|| -> io::Result<()> {
            check_and_create_dir(to.parent().unwrap())?;
            if fs::rename(file, &to).is_err() {
                // rename fails across filesystems; copy instead
                fs::copy(file, &to)?;
                fs::remove_file(file)?;
            }
            Ok(())
        })();

        match result {
            Ok(()) if to.exists() => {
                tracing::debug!(
                    "CacheHandler: Imported file {} as {}",
                    file.display(),
                    hv.fileid()
                );
                true
            }
            Ok(()) => {
                tracing::warn!("CacheHandler: Failed to move file {}", file.display());
                false
            }
            Err(e) => {
                tracing::warn!(
                    "CacheHandler: Encountered exception {e} when moving file {}",
                    file.display()
                );
                false
            }
        }
    }

    fn add_file_to_active_cache(&self, hv: &HVFile) {
        self.cache_count.fetch_add(1, Ordering::Relaxed);
        self.cache_size
            .fetch_add(hv.size() as i64, Ordering::Relaxed);
        self.update_stats();
    }

    /// Called every 10 seconds. Clearing 17 entries per call means each LRU bit lives up
    /// to about a week (1048576 / (8640 * 7) ≈ 17).
    pub fn cycle_lru_cache_table(&self) {
        let start = self.lru_clear_pointer.load(Ordering::Relaxed);
        let until = LRU_CACHE_SIZE.min(start + 17);
        for slot in &self.lru_cache_table[start..until] {
            slot.store(0, Ordering::Relaxed);
        }
        self.lru_clear_pointer.store(
            if until >= LRU_CACHE_SIZE { 0 } else { until },
            Ordering::Relaxed,
        );
    }

    /// Marks a served file as recently used, bumping its mtime if it was older than a
    /// week. Returns true if it was not already marked.
    pub fn mark_recently_accessed(&self, hv: &HVFile) -> bool {
        self.mark_recently_accessed_inner(hv, false)
    }

    fn mark_recently_accessed_inner(&self, hv: &HVFile, skip_meta_update: bool) -> bool {
        // Skip the first four nibbles (static range grouping). Nibbles 5-9 index the
        // table, nibble 10 picks the bit. Collisions only make the LRU slightly less exact.
        let hash = hv.hash();
        let index = usize::from_str_radix(&hash[4..9], 16).unwrap();
        let mask = 1u16 << u16::from_str_radix(&hash[9..10], 16).unwrap();

        let prev = self.lru_cache_table[index].fetch_or(mask, Ordering::Relaxed);
        let mark_file = prev & mask == 0;

        if mark_file && !skip_meta_update {
            let file = hv.local_path(&self.cache_dir);
            let nowtime = now_ms();
            if last_modified_ms(&file) < nowtime - WEEK_MS {
                let _ = filetime::set_file_mtime(&file, filetime::FileTime::now());
            }
        }
        mark_file
    }

    /// Allows one on-the-fly file verification every two seconds, to avoid CPU spikes.
    pub fn is_file_verification_on_cooldown(&self) -> bool {
        let nowtime = now_ms();
        let mut last = self.last_file_verification.lock().unwrap();
        if *last > nowtime - 2000 {
            return true;
        }
        *last = nowtime;
        false
    }

    #[cfg(test)]
    pub(crate) fn static_range_oldest_snapshot(&self) -> HashMap<String, i64> {
        self.static_range_oldest.lock().unwrap().clone()
    }

    #[cfg(test)]
    pub(crate) fn lru_bit(&self, hv: &HVFile) -> bool {
        let hash = hv.hash();
        let index = usize::from_str_radix(&hash[4..9], 16).unwrap();
        let mask = 1u16 << u16::from_str_radix(&hash[9..10], 16).unwrap();
        self.lru_cache_table[index].load(Ordering::Relaxed) & mask != 0
    }
}
