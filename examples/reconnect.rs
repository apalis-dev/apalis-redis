//! Keep a worker running across Redis restarts.
//!
//! When the Redis connection drops, the worker stops with an error. A `Monitor`
//! with `should_restart` brings it back, and `before_start` runs before every
//! (re)start. The connection is a `ConnectionManager`, which reconnects in the
//! background, so `before_start` waits for that: it sends `PING` until Redis
//! answers, backing off between tries. Once Redis is back it can still turn the
//! worker away for a short while (its previous registration hasn't timed out),
//! so repeated restarts also back off instead of retrying in a tight loop.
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
            let ping_conn = conn.clone();
            let backend = RedisStorage::new(conn.clone()).before_start(move |_| {
                let mut conn = ping_conn.clone();
                async move {
                    // A command on a ConnectionManager awaits any reconnect in progress.
                    // If the first PING finds the connection dead, it errors and starts
                    // a reconnect in the background; the next try waits for it.
                    let mut wait_ms = 100;
                    loop {
                        let res: redis::RedisResult<String> =
                            redis::cmd("PING").query_async(&mut conn).await;
                        if res.is_ok() {
                            break;
                        }
                        // 100 ms, 200 ms, 400 ms ... capped at 5 s.
                        tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                        wait_ms = (wait_ms * 2).min(5_000);
                    }
                    // Redis is up, but it may still hold this worker's previous
                    // registration and refuse the restart until that times out.
                    // Back off on repeated restarts so the Monitor doesn't spin.
                    if restarts > 0 {
                        let ms = (100u64 << (restarts - 1).min(16)).min(5_000);
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                    }
                    Ok(())
                }
            });
            WorkerBuilder::new("reconnect-worker")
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
