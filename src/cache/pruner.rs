//! Port of `hath.base.CachePruner`: background thread that keeps the cache under the
//! size limit and stops the client when the disk fills up.

use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use super::CacheHandler;

pub struct CachePruner;

impl CachePruner {
    /// Starts the pruner thread. It exits once the client is shutting down.
    pub fn spawn(handler: Arc<CacheHandler>) -> JoinHandle<()> {
        thread::Builder::new()
            .name("CachePruner".into())
            .spawn(move || Self::run(&handler, Duration::from_secs(1)))
            .expect("failed to spawn cache pruner thread")
    }

    pub(crate) fn run(handler: &CacheHandler, tick: Duration) {
        let env = handler.env();
        let mut cache_check_ticks = 0;
        let mut disk_check_ticks = 0;

        loop {
            let cache_limit = env.disk_limit_bytes();
            let cache_size = handler.cache_size_with_overhead();

            if cache_size > cache_limit {
                tracing::info!(
                    "CacheHandler: Cache is currently {:.3}% over the limit, aggressively pruning until the limit is met",
                    (100.0 * cache_size as f64 / cache_limit as f64) - 100.0
                );
                handler.check_and_prune_cache();
            } else {
                cache_check_ticks += 1;
                if cache_check_ticks > handler.check_frequency() {
                    handler.check_and_prune_cache();
                    cache_check_ticks = 0;
                }

                disk_check_ticks += 1;
                if disk_check_ticks > 300 {
                    if !handler.has_free_disk_space() {
                        // disk is full and it's not on us. time to shut down so we don't add to the damage.
                        env.die_with_error(&format!(
                            "The free disk space has dropped below the minimum allowed threshold. H@H cannot safely continue.\nFree up space for H@H, or reduce the cache size from the H@H settings page:\nhttps://e-hentai.org/hentaiathome.php?cid={}",
                            env.client_id()
                        ));
                    }
                    disk_check_ticks = 0;
                }
            }

            thread::sleep(tick);

            if env.is_shutting_down() {
                break;
            }
        }

        tracing::debug!("CacheHandler: Pruner thread exited due to client shutdown");
    }
}
