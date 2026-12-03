//! Keep a worker running across Redis restarts.
//!
//! When the Redis connection drops, the worker stops with an error. A `Monitor`
//! with `should_restart` brings it back, and `before_start` runs before every
//! (re)start. The connection is a `ConnectionManager`, which reconnects in the
//! background, so `before_start` waits for that: it sends `PING` until Redis
//! answers, backing off between tries, and gives up with an error after 30 s.
//! Each restart uses a new worker name: Redis keeps the previous worker
//! registered for a while and would turn away a new one with the same name.
//! Jobs the old worker had in flight are re-queued by a live worker once the
//! old one counts as orphaned (`heartbeat_interval` x `missed_heartbeats`,
//! 5 minutes by default), so lower those if that is too slow for you.
//!
//! Run it, then restart Redis (e.g. `docker restart <redis>`) while it works:
//!   REDIS_URL=redis://127.0.0.1:6379 cargo run --example reconnect
use std::{env, time::Duration};

use apalis::prelude::*;
use apalis_redis::RedisStorage;

async fn task(job: u32) -> Result<(), BoxDynError> {
    tokio::time::sleep(Duration::from_millis(500)).await;
    println!("done {job}");
    Ok(())
}

#[tokio::main]
async fn main() {
    let url = env::var("REDIS_URL").unwrap();
    let conn = apalis_redis::connect(url.as_str()).await.unwrap();

    // Producer: one job every 200 ms, so you can watch processing resume after a restart.
    let mut storage = RedisStorage::new(conn.clone());
    tokio::spawn(async move {
        let mut i = 0u32;
        loop {
            if let Err(e) = storage.push(i).await {
                eprintln!("push {i} failed: {e}");
            }
            i = i.wrapping_add(1);
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    });

    Monitor::new()
        .register(move |restarts| {
            let backend = RedisStorage::new(conn.clone()).before_start(move |b| {
                let mut conn = b.get_connection().clone();
                async move {
                    // A command on a ConnectionManager awaits any reconnect in progress.
                    // If the first PING finds the connection dead, it errors and starts
                    // a reconnect in the background; the next try waits for it.
                    let wait_for_redis = async {
                        let mut wait_ms = 100;
                        loop {
                            let res: redis::RedisResult<String> =
                                redis::cmd("PING").query_async(&mut conn).await;
                            if res.is_ok() {
                                return;
                            }
                            // 100 ms, 200 ms, 400 ms ... capped at 5 s.
                            tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                            wait_ms = (wait_ms * 2).min(5_000);
                        }
                    };
                    // Give up after MAX_WAIT and return an error, so the failure is
                    // reported instead of waiting forever. A single PING can block
                    // while the ConnectionManager retries, so bound the whole wait.
                    const MAX_WAIT: Duration = Duration::from_secs(30);
                    tokio::time::timeout(MAX_WAIT, wait_for_redis)
                        .await
                        .map_err(|_| {
                            eprintln!("redis still unreachable after {MAX_WAIT:?}");
                            redis::RedisError::from(std::io::Error::new(
                                std::io::ErrorKind::TimedOut,
                                "redis still unreachable",
                            ))
                            .into()
                        })
                }
            });
            // A new name per restart: Redis keeps the previous worker registered until
            // it times out and turns away a new worker with the same name.
            WorkerBuilder::new(format!("reconnect-worker-{restarts}"))
                .backend(backend)
                .build(task)
        })
        .should_restart(|_, err| {
            eprintln!("worker stopped ({err}), restarting");
            true
        })
        .run()
        .await
        .unwrap();
}
