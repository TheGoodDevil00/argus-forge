use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::future::join_all;
use parking_lot::Mutex;

use argus_forge::testing::FakeClock;
use argus_forge::{ErrorCode, RateLimiter, TokenBucketRateLimiter, WorkerPool};

#[tokio::test]
async fn stress_rate_limiter_accuracy_under_contention() {
    let clock = Arc::new(FakeClock::new(1_000.0, None, false));
    let limiter = Arc::new(
        TokenBucketRateLimiter::new(20.0, 5.0, "stress", None, Some(clock.clone()), None).unwrap(),
    );

    let allowed = Arc::new(AtomicUsize::new(0));
    let futs = (0..100).map(|_| {
        let lim = limiter.clone();
        let cnt = allowed.clone();
        async move {
            if lim.allow("shared-key", 1.0).await.unwrap().allowed {
                cnt.fetch_add(1, Ordering::SeqCst);
            }
        }
    });
    join_all(futs).await;
    assert_eq!(allowed.load(Ordering::SeqCst), 5);

    let second_wave = Arc::new(AtomicUsize::new(0));
    for _ in 0..4 {
        clock.advance(0.25);
        let wave_futs = (0..25).map(|_| {
            let lim = limiter.clone();
            let cnt = second_wave.clone();
            async move {
                if lim.allow("shared-key", 1.0).await.unwrap().allowed {
                    cnt.fetch_add(1, Ordering::SeqCst);
                }
            }
        });
        join_all(wave_futs).await;
    }
    assert_eq!(second_wave.load(Ordering::SeqCst), 20);
}

#[tokio::test]
async fn stress_worker_pool_no_lost_or_duplicated_jobs_on_drain() {
    let pool = Arc::new(
        WorkerPool::new(8, 200, "stress-pool", Some(1.0), Some(10.0), None, None).unwrap(),
    );
    pool.start_pool().await.unwrap();

    let processed = Arc::new(Mutex::new(Vec::<usize>::new()));
    let accepted = Arc::new(Mutex::new(Vec::<usize>::new()));

    let mut producers = Vec::with_capacity(150);
    for i in 0..150 {
        let p = pool.clone();
        let proc_list = processed.clone();
        let acc_list = accepted.clone();
        producers.push(tokio::spawn(async move {
            let res = p
                .submit(None, move || {
                    let pl = proc_list.clone();
                    async move {
                        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                        pl.lock().push(i);
                        Ok(i)
                    }
                })
                .await;
            match res {
                Ok(val) => acc_list.lock().push(val),
                Err(err) if err.code == ErrorCode::Backpressure => {}
                Err(err) => panic!("unexpected worker pool error: {err}"),
            }
        }));
    }

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let stop_pool = pool.clone();
    let stop_handle = tokio::spawn(async move { stop_pool.stop_pool().await.unwrap() });

    for p in producers {
        p.await.unwrap();
    }
    stop_handle.await.unwrap();

    let mut proc_sorted = processed.lock().clone();
    let mut acc_sorted = accepted.lock().clone();
    proc_sorted.sort_unstable();
    acc_sorted.sort_unstable();
    let unique: HashSet<usize> = proc_sorted.iter().copied().collect();

    assert_eq!(proc_sorted, acc_sorted);
    assert_eq!(proc_sorted.len(), unique.len());
    assert!(!proc_sorted.is_empty());
    assert!(!pool.is_running());
}
