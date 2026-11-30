use std::time::Duration;

use tokio::sync::Mutex;
use tokio::time::Instant;

/// Caps how many requests start per second, for every request a client sends,
/// retries included.
pub struct Pacer {
    /// Minimum gap between two requests: one second divided by the QPS limit.
    pub min_gap: Duration,
    /// Earliest time the next request may be sent. Each request claims the
    /// slot and moves it on by `min_gap`, so requests leave evenly spaced
    /// however many are waiting.
    next_slot: Mutex<Instant>,
}

impl Pacer {
    /// `qps` must be at least 1.
    pub fn new(qps: u32) -> Self {
        Self { min_gap: Duration::from_secs(1) / qps, next_slot: Mutex::new(Instant::now()) }
    }

    /// Wait for this request's turn.
    pub async fn wait(&self) {
        let slot = {
            let mut next = self.next_slot.lock().await;
            let slot = (*next).max(Instant::now());
            *next = slot + self.min_gap;
            slot
        };
        tokio::time::sleep_until(slot).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn requests_leave_one_gap_apart_however_many_wait() {
        let pacer = std::sync::Arc::new(Pacer::new(20)); // one every 50 ms
        let started = std::time::Instant::now();

        let waits: Vec<_> = (0..4)
            .map(|_| {
                let p = pacer.clone();
                tokio::spawn(async move { p.wait().await })
            })
            .collect();
        for w in waits {
            w.await.unwrap();
        }

        assert!(started.elapsed() >= Duration::from_millis(140), "{:?}", started.elapsed());
    }
}
