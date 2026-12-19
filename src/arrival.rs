use std::time::Duration;

impl crate::Load {
    pub fn paced_bytes(self) -> bool {
        self.bandwidth.is_some()
            || self.agent_bandwidth.is_some()
            || self.worker_bandwidth.is_some()
    }

    pub fn byte_interval(
        self,
        bytes: usize,
        workers: u64,
        agents: u64,
    ) -> anyhow::Result<Duration> {
        let limits = [
            (self.bandwidth, workers * agents),
            (self.agent_bandwidth, workers),
            (self.worker_bandwidth, 1),
        ];
        let nanos = limits
            .into_iter()
            .filter_map(|(limit, shares)| {
                limit.map(|rate| {
                    (bytes as u128 * u128::from(shares) * 1_000_000_000).div_ceil(u128::from(rate))
                })
            })
            .max()
            .unwrap_or(0);
        Ok(Duration::new(
            u64::try_from(nanos / 1_000_000_000)?,
            (nanos % 1_000_000_000) as u32,
        ))
    }
}

pub fn offset(index: u64, rate: u64, burst: Option<u64>, ramp: Option<(u64, u64)>) -> Duration {
    let index = burst.map_or(index, |n| index - index % n);
    if let Some((end, seconds)) = ramp
        && end != rate
    {
        let start = rate as f64;
        let slope = (end as f64 - start) / seconds as f64;
        let twice = 2.0 * index as f64;
        let instantaneous = (start * start + slope * twice).max(0.0).sqrt();
        return Duration::from_secs_f64(twice / (start + instantaneous));
    }
    Duration::from_secs(index / rate) + Duration::from_nanos(index % rate * 1_000_000_000 / rate)
}

pub struct Poisson {
    rng: fastrand::Rng,
    mean_s: f64,
    elapsed_s: f64,
}

impl Poisson {
    pub fn new(seed: u64, stream: u64, streams: u64, rate: u64) -> Self {
        Self {
            rng: fastrand::Rng::with_seed(seed.wrapping_add(stream).rotate_left(31)),
            mean_s: streams as f64 / rate as f64,
            elapsed_s: 0.0,
        }
    }

    pub fn next_offset(&mut self) -> Duration {
        self.elapsed_s -= (-self.rng.f64()).ln_1p() * self.mean_s;
        Duration::from_secs_f64(self.elapsed_s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ramp_offsets_integrate_to_request_indices() -> anyhow::Result<()> {
        for (start, end) in [(1, 100), (100, 0), (42, 42)] {
            let load = crate::Load {
                rate: Some(start),
                end_rate: Some(end),
                duration_s: Some(3),
                ..Default::default()
            };
            let count = load.scheduled(1)?.unwrap();
            assert_eq!(count, (3 * (start + end)).div_ceil(2));
            for i in 0..count {
                let t = offset(i, start, None, Some((end, 3))).as_secs_f64();
                assert!(t < 3.0);
                let integrated = t * (start as f64 + (end as f64 - start as f64) * t / 6.0);
                assert!((integrated - i as f64).abs() < 1e-6);
                assert_eq!(
                    offset(i, start, Some(3), None),
                    offset(i - i % 3, start, None, None)
                );
            }
        }
        Ok(())
    }

    #[test]
    fn seeded_intervals_have_exponential_quantiles() {
        let mut stream = Poisson::new(42, 3, 10, 1000);
        let mut replay = Poisson::new(42, 3, 10, 1000);
        let mut previous = Duration::ZERO;
        let mut gaps = Vec::new();
        for _ in 0..50000 {
            let at = stream.next_offset();
            assert_eq!(at, replay.next_offset());
            gaps.push((at - previous).as_micros());
            previous = at;
        }
        gaps.sort_unstable();
        assert!((6700..7200).contains(&gaps[25000]));
        assert!((28500..31500).contains(&gaps[47500]));
        assert!((490..510).contains(&previous.as_secs()));
    }
}
