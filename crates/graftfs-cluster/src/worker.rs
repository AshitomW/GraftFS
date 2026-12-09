//! Reusable background worker loop abstraction with `MissedTickBehavior::Delay`.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

/// Spawns a cancellation-safe periodic background loop that never burst-catches up after slow ticks.
pub fn spawn_periodic_loop<F, Fut>(
    period: Duration,
    running: Arc<AtomicBool>,
    mut task: F,
) -> JoinHandle<()>
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(period);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        while running.load(Ordering::Relaxed) {
            ticker.tick().await;
            if !running.load(Ordering::Relaxed) {
                break;
            }
            task().await;
        }
    })
}
