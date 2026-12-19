use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::{Duration, Instant},
};
use tokio::sync::watch;

pub struct AutoTerm {
    completed: AtomicU64,
    bytes: AtomicU64,
    failed: AtomicU64,
    pub stable: watch::Sender<bool>,
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
pub struct Sample {
    pub ops_s: f64,
    pub bytes_s: f64,
    pub healthy: bool,
}

pub struct Stability {
    samples: VecDeque<Sample>,
    window: usize,
    tolerance: f64,
}

impl Stability {
    pub fn new(load: crate::Load) -> Self {
        let window = load.autoterm_window_s.unwrap_or(15) as usize;
        Self {
            samples: VecDeque::with_capacity(window),
            window,
            tolerance: load.autoterm_tolerance.unwrap_or(7.5),
        }
    }

    pub fn observe(&mut self, sample: Sample) -> bool {
        if !sample.healthy || sample.ops_s <= 0.0 {
            self.samples.clear();
            return false;
        }
        if self.samples.len() == self.window {
            self.samples.pop_front();
        }
        self.samples.push_back(sample);
        self.samples.len() == self.window
            && steady(
                self.samples.iter().map(|sample| sample.ops_s),
                self.tolerance,
            )
            && steady(
                self.samples.iter().map(|sample| sample.bytes_s),
                self.tolerance,
            )
    }
}

impl AutoTerm {
    pub fn new() -> Self {
        Self {
            completed: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            stable: watch::Sender::new(false),
        }
    }

    pub fn record(&self, result: &anyhow::Result<u64>) {
        match result {
            Ok(bytes) => {
                self.bytes.fetch_add(*bytes, Relaxed);
                self.completed.fetch_add(1, Relaxed);
            }
            Err(_) => {
                self.failed.fetch_add(1, Relaxed);
            }
        }
    }

    pub async fn monitor(
        &self,
        start: Instant,
        deadline: Instant,
        mut observe: impl FnMut(Sample) -> bool,
    ) {
        let mut tick = tokio::time::interval_at(
            (start + Duration::from_secs(1)).into(),
            Duration::from_secs(1),
        );
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let (mut previous_time, mut previous_ops, mut previous_bytes, mut previous_failed) =
            (start, 0, 0, 0);
        loop {
            tick.tick().await;
            let now = Instant::now();
            if now >= deadline || *self.stable.borrow() {
                return;
            }
            let seconds = (now - previous_time).as_secs_f64();
            let ops = self.completed.load(Relaxed);
            let bytes = self.bytes.load(Relaxed);
            let failed = self.failed.load(Relaxed);
            if !observe(Sample {
                ops_s: (ops - previous_ops) as f64 / seconds,
                bytes_s: (bytes - previous_bytes) as f64 / seconds,
                healthy: failed == previous_failed,
            }) {
                return;
            }
            (previous_time, previous_ops, previous_bytes, previous_failed) =
                (now, ops, bytes, failed);
        }
    }
}

fn steady(samples: impl Iterator<Item = f64> + Clone, tolerance: f64) -> bool {
    let count = samples.clone().count();
    let mean = samples.clone().sum::<f64>() / count as f64;
    let allowed = mean * tolerance / 100.0;
    samples
        .into_iter()
        .all(|sample| (sample - mean).abs() <= allowed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checks_entire_window_against_its_mean() {
        assert!(steady([99.0, 100.0, 101.0].into_iter(), 2.0));
        assert!(steady([0.0, 0.0, 0.0].into_iter(), 2.0));
        assert!(!steady([90.0, 100.0, 110.0].into_iter(), 2.0));
    }
}
