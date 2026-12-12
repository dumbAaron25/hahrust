//! Integration tests for the cache module, using a fake environment.

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use sha1::{Digest, Sha1};
use tempfile::TempDir;

use super::handler::{LRU_CACHE_SIZE, now_ms};
use super::pruner::CachePruner;
use super::{CacheEnv, CacheError, CacheHandler, HVFile, persist};

struct TestEnv {
    root: TempDir,
    ranges: Mutex<HashSet<String>>,
    range_count: usize,
    disk_limit: AtomicI64,
    rescan: bool,
    verify: bool,
    shutting_down: AtomicBool,
    died: Mutex<Option<String>>,
    blacklist: Mutex<Vec<String>>,
    stats: Mutex<(i64, i64)>,
}

impl TestEnv {
    fn new(ranges: &[&str]) -> TestEnv {
        let root = tempfile::tempdir().unwrap();
        for d in ["cache", "temp", "data"] {
            fs::create_dir(root.path().join(d)).unwrap();
        }
        TestEnv {
            root,
            ranges: Mutex::new(ranges.iter().map(|s| s.to_string()).collect()),
            // at least the number of first-level dirs (skips the 30 s wait), and at most 20
            // (an empty cache is not fatal)
            range_count: 20,
            disk_limit: AtomicI64::new(1 << 40),
            rescan: false,
            verify: false,
            shutting_down: AtomicBool::new(false),
            died: Mutex::new(None),
            blacklist: Mutex::new(vec![]),
            stats: Mutex::new((0, 0)),
        }
    }
}

impl CacheEnv for TestEnv {
    fn cache_dir(&self) -> PathBuf {
        self.root.path().join("cache")
    }
    fn temp_dir(&self) -> PathBuf {
        self.root.path().join("temp")
    }
    fn data_dir(&self) -> PathBuf {
        self.root.path().join("data")
    }
    fn is_rescan_cache(&self) -> bool {
        self.rescan
    }
    fn is_verify_cache(&self) -> bool {
        self.verify
    }
    fn is_skip_free_space_check(&self) -> bool {
        true
    }
    fn disk_limit_bytes(&self) -> i64 {
        self.disk_limit.load(Ordering::Relaxed)
    }
    fn disk_min_remaining_bytes(&self) -> i64 {
        0
    }
    fn file_system_block_size(&self) -> i64 {
        4096
    }
    fn static_range_count(&self) -> usize {
        self.range_count
    }
    fn is_static_range(&self, fileid: &str) -> bool {
        self.ranges.lock().unwrap().contains(&fileid[0..4])
    }
    fn client_id(&self) -> i64 {
        1
    }
    fn set_cache_stats(&self, c: i64, s: i64) {
        *self.stats.lock().unwrap() = (c, s);
    }
    fn get_blacklist(&self, _d: i64) -> Option<Vec<String>> {
        Some(self.blacklist.lock().unwrap().clone())
    }
    fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Relaxed)
    }
    fn die_with_error(&self, m: &str) {
        *self.died.lock().unwrap() = Some(m.to_string());
    }
}

/// Writes a valid cache file with the given content into `dir` and returns its HVFile.
/// `prefix` sets the first hex digits; the rest of the name is the real SHA-1 unless
/// `prefix` is non-empty (then only size is consistent).
fn make_file(dir: &Path, content: &[u8], prefix: &str, age_days: u64) -> HVFile {
    let mut sha = crate::tools::binary_to_hex(&Sha1::digest(content));
    sha.replace_range(0..prefix.len(), prefix);
    let fileid = format!("{sha}-{}-jpg", content.len());
    fs::create_dir_all(dir).unwrap();
    let p = dir.join(&fileid);
    fs::write(&p, content).unwrap();
    let t = SystemTime::now() - Duration::from_secs(age_days * 86400);
    filetime::set_file_mtime(&p, filetime::FileTime::from_system_time(t)).unwrap();
    HVFile::from_fileid(&fileid).unwrap()
}

fn range_dir(env: &TestEnv, range: &str) -> PathBuf {
    env.cache_dir().join(&range[0..2]).join(&range[2..4])
}

fn start(env: &Arc<TestEnv>) -> CacheHandler {
    let mut h = CacheHandler::new(env.clone() as Arc<dyn CacheEnv>).unwrap();
    h.prune_delays = (Duration::ZERO, Duration::ZERO);
    h
}

#[test]
fn rescan_counts_files_and_cleans_up() {
    let env = Arc::new(TestEnv::new(&["aaaa", "bbbb"]));
    let a1 = make_file(&range_dir(&env, "aaaa"), b"one", "aaaa", 1);
    let _a2 = make_file(&range_dir(&env, "aaaa"), b"two!", "aaaa", 30);
    // not in an assigned static range: deleted
    let c = make_file(&range_dir(&env, "cccc"), b"three", "cccc", 1);
    // wrong size in the name: deleted
    fs::write(
        range_dir(&env, "aaaa").join(format!("aaaa{}-99-jpg", "0".repeat(36))),
        b"x",
    )
    .unwrap();
    // left in the first-level directory: relocated
    let b = make_file(&env.cache_dir().join("bb"), b"misplaced", "bbbb", 1);
    // temp orphan deleted, protected names kept
    fs::write(env.temp_dir().join("junk"), b"").unwrap();
    fs::write(env.temp_dir().join("log_out"), b"").unwrap();

    let h = start(&env);
    assert_eq!(h.cache_count(), 3);
    assert_eq!(h.cache_size_with_overhead(), (3 + 4 + 9) + 3 * 2048);
    assert_eq!(
        *env.stats.lock().unwrap(),
        (3, h.cache_size_with_overhead())
    );
    assert!(h.local_path(&b).exists());
    assert!(!env.cache_dir().join("bb").join(b.fileid()).exists());
    assert!(!h.local_path(&c).exists());
    assert!(!range_dir(&env, "cccc").exists());
    assert!(!env.temp_dir().join("junk").exists());
    assert!(env.temp_dir().join("log_out").exists());

    // a1 is younger than a week, so it starts marked in the LRU table
    assert!(h.lru_bit(&a1));
    let ages = h.static_range_oldest_snapshot();
    assert_eq!(ages.len(), 2);
    assert!(ages["aaaa"] < now_ms() - 29 * 86_400_000);
}

#[test]
fn verify_cache_drops_files_with_bad_hash() {
    let genuine_sha = crate::tools::binary_to_hex(&Sha1::digest(b"genuine"));
    let genuine_range = genuine_sha[0..4].to_string();
    let mut e = TestEnv::new(&["aaaa", &genuine_range]);
    e.verify = true;
    let env = Arc::new(e);
    let forged = make_file(&range_dir(&env, "aaaa"), b"forged", "aaaa", 1);
    let genuine = make_file(&range_dir(&env, &genuine_range), b"genuine", "", 1);
    let h = start(&env);
    assert!(!h.local_path(&forged).exists());
    assert!(h.local_path(&genuine).exists());
    assert_eq!(h.cache_count(), 1);
}

#[test]
fn persistent_state_gives_fast_startup_and_is_consumed() {
    let env = Arc::new(TestEnv::new(&["aaaa"]));
    let f = make_file(&range_dir(&env, "aaaa"), b"payload", "aaaa", 30);
    let h = start(&env);
    assert!(h.mark_recently_accessed(&f));
    h.terminate_cache();
    drop(h);
    assert!(persist::state_path(&env.data_dir()).exists());

    // remove the file behind the cache's back: a fast startup does not notice
    fs::remove_file(f.local_path(&env.cache_dir())).unwrap();
    let h = start(&env);
    assert_eq!(h.cache_count(), 1);
    assert!(h.lru_bit(&f));
    assert!(
        !persist::state_path(&env.data_dir()).exists(),
        "state is deleted once loaded"
    );

    // without a clean shutdown the next start rescans
    drop(h);
    let h = start(&env);
    assert_eq!(h.cache_count(), 0);
}

#[test]
fn java_pcache_files_force_rescan_and_are_removed() {
    let env = Arc::new(TestEnv::new(&["aaaa"]));
    make_file(&range_dir(&env, "aaaa"), b"payload", "aaaa", 1);
    let h = start(&env);
    h.terminate_cache();
    drop(h);
    for n in persist::LEGACY_JAVA_FILES {
        fs::write(env.data_dir().join(n), b"\xac\xed\x00\x05").unwrap();
    }
    make_file(&range_dir(&env, "aaaa"), b"another", "aaaa", 1);

    let h = start(&env);
    assert_eq!(
        h.cache_count(),
        2,
        "rescanned instead of using the stale state"
    );
    for n in persist::LEGACY_JAVA_FILES {
        assert!(!env.data_dir().join(n).exists());
    }
}

#[test]
fn corrupt_state_file_forces_rescan() {
    let env = Arc::new(TestEnv::new(&["aaaa"]));
    make_file(&range_dir(&env, "aaaa"), b"payload", "aaaa", 1);
    let h = start(&env);
    h.terminate_cache();
    drop(h);
    let p = persist::state_path(&env.data_dir());
    let mut b = fs::read(&p).unwrap();
    b[13] ^= 0xff;
    fs::write(&p, b).unwrap();
    make_file(&range_dir(&env, "aaaa"), b"another", "aaaa", 1);
    assert_eq!(start(&env).cache_count(), 2);
}

#[test]
fn empty_cache_with_many_static_ranges_is_fatal() {
    let mut e = TestEnv::new(&["aaaa"]);
    e.range_count = 21;
    // 21 >= number of l1 dirs, so no 30 s wait
    let env = Arc::new(e);
    match CacheHandler::new(env as Arc<dyn CacheEnv>) {
        Err(CacheError::Fatal { fast_shutdown, .. }) => assert!(fast_shutdown),
        other => panic!("expected fatal error, got {:?}", other.map(|_| ())),
    }
}

#[test]
fn pruning_removes_oldest_range_files_first() {
    let env = Arc::new(TestEnv::new(&["aaaa", "bbbb"]));
    let old1 = make_file(&range_dir(&env, "aaaa"), b"old-1", "aaaa", 200);
    let old2 = make_file(&range_dir(&env, "aaaa"), b"old-22", "aaaa", 190);
    let keep = make_file(&range_dir(&env, "aaaa"), b"newer", "aaaa", 100);
    let other = make_file(&range_dir(&env, "bbbb"), b"other", "bbbb", 10);
    let h = start(&env);
    assert_eq!(h.cache_count(), 4);

    // over the limit: prune one pass from the oldest range
    env.disk_limit
        .store(h.cache_size_with_overhead() - 1, Ordering::Relaxed);
    h.check_and_prune_cache();
    // 200 days old -> window of 30 days, so files up to 170 days old go
    assert!(!h.local_path(&old1).exists());
    assert!(!h.local_path(&old2).exists());
    assert!(h.local_path(&keep).exists());
    assert!(h.local_path(&other).exists());
    assert_eq!(h.cache_count(), 2);
    let ages = h.static_range_oldest_snapshot();
    assert!(ages["aaaa"] < now_ms() - 99 * 86_400_000);
    assert_eq!(h.check_frequency(), 0);

    // plenty of room: back to a slow check
    env.disk_limit.store(1 << 40, Ordering::Relaxed);
    h.check_and_prune_cache();
    assert_eq!(h.check_frequency(), 600);
}

#[test]
fn pruning_last_file_removes_range() {
    let env = Arc::new(TestEnv::new(&["aaaa"]));
    let f = make_file(&range_dir(&env, "aaaa"), b"x", "aaaa", 5);
    let h = start(&env);
    env.disk_limit.store(1, Ordering::Relaxed);
    h.check_and_prune_cache();
    assert!(!h.local_path(&f).exists());
    assert!(!range_dir(&env, "aaaa").exists());
    assert!(h.static_range_oldest_snapshot().is_empty());
}

#[test]
fn lru_marking_and_cycling() {
    let env = Arc::new(TestEnv::new(&["aaaa"]));
    let f = make_file(&range_dir(&env, "aaaa"), b"payload", "aaaa", 30);
    let h = start(&env);
    assert!(!h.lru_bit(&f));
    let before = super::handler::last_modified_ms(&h.local_path(&f));

    assert!(h.mark_recently_accessed(&f));
    assert!(!h.mark_recently_accessed(&f), "second mark is a no-op");
    let after = super::handler::last_modified_ms(&h.local_path(&f));
    assert!(after > before + 29 * 86_400_000, "mtime was bumped");

    // a full sweep of the table clears every bit and wraps the pointer
    for _ in 0..LRU_CACHE_SIZE.div_ceil(17) {
        h.cycle_lru_cache_table();
    }
    assert!(!h.lru_bit(&f));
}

#[test]
fn import_and_blacklist() {
    let env = Arc::new(TestEnv::new(&["aaaa", "bbbb"]));
    let h = start(&env);
    assert_eq!(h.cache_count(), 0);

    let tmp = env.temp_dir().join("incoming");
    let hv = make_file(&tmp, b"downloaded", "bbbb", 0);
    assert!(h.import_file_to_cache(&tmp.join(hv.fileid()), &hv));
    assert!(h.local_path(&hv).exists());
    assert_eq!(h.cache_count(), 1);
    assert!(h.lru_bit(&hv));
    assert!(h.static_range_oldest_snapshot().contains_key("bbbb"));

    env.blacklist.lock().unwrap().push(hv.fileid());
    env.blacklist.lock().unwrap().push("not-a-fileid".into());
    h.process_blacklist(43200);
    assert!(!h.local_path(&hv).exists());
    assert_eq!(h.cache_count(), 0);
}

#[test]
fn verification_cooldown() {
    let env = Arc::new(TestEnv::new(&[]));
    let h = start(&env);
    assert!(!h.is_file_verification_on_cooldown());
    assert!(h.is_file_verification_on_cooldown());
}

#[test]
fn pruner_stops_on_shutdown() {
    let env = Arc::new(TestEnv::new(&["aaaa"]));
    let f = make_file(&range_dir(&env, "aaaa"), b"x", "aaaa", 5);
    let h = Arc::new(start(&env));
    env.disk_limit.store(1, Ordering::Relaxed);
    let h2 = h.clone();
    let t = std::thread::spawn(move || CachePruner::run(&h2, Duration::from_millis(5)));
    std::thread::sleep(Duration::from_millis(50));
    env.shutting_down.store(true, Ordering::Relaxed);
    t.join().unwrap();
    assert!(
        !h.local_path(&f).exists(),
        "pruner freed space while over the limit"
    );
    assert!(env.died.lock().unwrap().is_none());
}
