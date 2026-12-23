
// Throwaway timing harness: first put into a cache that was loaded at about twice its capacity.
#[cfg(test)]
mod lock_hold_bench {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use rand::SeedableRng;
    use rand::rngs::StdRng;
    use xet_runtime::config::XetConfig;

    use super::super::{CacheConfig, ChunkCache};
    use super::DiskCache;
    use super::test_utils::random_key;
    use crate::cas_types::ChunkRange;

    fn env_u64(name: &str) -> u64 {
        std::env::var(name).unwrap().parse().unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore]
    async fn lock_hold_bench() {
        const CHUNK_LEN: u32 = 64 << 10;
        let capacity = env_u64("BENCH_CAPACITY");
        let item_bytes = env_u64("BENCH_ITEM_BYTES");
        let cache_dir = tempfile::TempDir::new_in(std::env::var("BENCH_DIR").unwrap()).unwrap();

        let num_chunks = (item_bytes / CHUNK_LEN as u64) as u32;
        let range = ChunkRange::new(0, num_chunks);
        let offsets: Vec<u32> = (0..=num_chunks).map(|i| i * CHUNK_LEN).collect();
        let data: Vec<u8> = (0..num_chunks * CHUNK_LEN).map(|i| (i % 251) as u8).collect();
        let mut rng = StdRng::seed_from_u64(42);

        // fill the directory to twice the capacity through a cache that is large enough to hold it
        let num_items = 2 * capacity / item_bytes;
        {
            let config = CacheConfig {
                cache_directory: cache_dir.path().to_path_buf(),
                cache_size: 4 * capacity,
            };
            let fill = DiskCache::initialize(&XetConfig::new(), &config).unwrap();
            for _ in 0..num_items {
                fill.put(&random_key(&mut rng), &range, &offsets, &data).await.unwrap();
            }
        }

        let config = CacheConfig {
            cache_directory: cache_dir.path().to_path_buf(),
            cache_size: capacity,
        };
        let start = Instant::now();
        let cache = DiskCache::initialize(&XetConfig::new(), &config).unwrap();
        let init = start.elapsed();
        let (items_before, bytes_before) = (cache.num_items().await, cache.total_bytes().await);

        // a get of a key that is not cached only takes the state read lock, so its latency is the lock wait
        let stop = Arc::new(AtomicBool::new(false));
        let getter = {
            let (cache, stop, missing_key) = (cache.clone(), stop.clone(), random_key(&mut rng));
            tokio::spawn(async move {
                let (mut max_wait, mut num_gets, mut last) = (Duration::ZERO, 0u64, Instant::now());
                while !stop.load(Ordering::Relaxed) {
                    // from one finished get to the next, so a stall while rescheduled counts as well
                    assert!(cache.get(&missing_key, &range).await.unwrap().is_none());
                    let now = Instant::now();
                    max_wait = max_wait.max(now - last);
                    last = now;
                    num_gets += 1;
                    tokio::task::yield_now().await;
                }
                (max_wait, num_gets)
            })
        };
        // a plain thread taking the state read lock directly: the lock wait without the async scheduler
        let prober = {
            let (state, stop) = (cache.state.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut max_wait = Duration::ZERO;
                while !stop.load(Ordering::Relaxed) {
                    let start = Instant::now();
                    drop(state.blocking_read());
                    max_wait = max_wait.max(start.elapsed());
                    std::thread::yield_now();
                }
                max_wait
            })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;

        // the put runs as its own task, as it does in the download path
        let put = {
            let (cache, key) = (cache.clone(), random_key(&mut rng));
            tokio::spawn(async move {
                let start = Instant::now();
                cache.put(&key, &range, &offsets, &data).await.unwrap();
                start.elapsed()
            })
            .await
            .unwrap()
        };
        stop.store(true, Ordering::Relaxed);
        let max_lock_wait = prober.join().unwrap();
        let (max_wait, num_gets) = getter.await.unwrap();

        let (items_after, bytes_after) = (cache.num_items().await, cache.total_bytes().await);
        println!(
            "BENCH {} capacity={capacity} item_bytes={item_bytes} loaded_items={items_before} loaded_bytes={bytes_before} \
             evicted_items={} items_after={items_after} bytes_after={bytes_after} init_ms={:.1} put_ms={:.1} \
             max_lock_wait_ms={:.2} max_get_wait_ms={:.2} gets={num_gets}",
            std::env::var("BENCH_LABEL").unwrap(),
            items_before + 1 - items_after,
            init.as_secs_f64() * 1e3,
            put.as_secs_f64() * 1e3,
            max_lock_wait.as_secs_f64() * 1e3,
            max_wait.as_secs_f64() * 1e3,
        );
    }
}
