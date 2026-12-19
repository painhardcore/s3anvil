use crate::KeyOrder;
use fastrand::Rng;

#[derive(Clone, Copy)]
pub struct Sampler {
    order: KeyOrder,
    count: u64,
    seed: u64,
    zipf_area: f64,
}

const ZIPF_EXPONENT: f64 = 0.99;

impl Sampler {
    pub fn new(order: KeyOrder, count: u64, seed: u64) -> Self {
        let zipf_area = if matches!(order, KeyOrder::Zipfian | KeyOrder::Latest) {
            let power = 1.0 - ZIPF_EXPONENT;
            1.0 + ((count as f64).powf(power) - 1.0) / power
        } else {
            0.0
        };
        Self {
            order,
            count,
            seed,
            zipf_area,
        }
    }

    pub fn select(self, index: u64, global: u64) -> u64 {
        let n = self.count;
        if n == 1 {
            return 0;
        }
        let mut rng = Rng::with_seed(self.seed ^ global);
        match self.order {
            KeyOrder::Sequential => index % n,
            KeyOrder::Random => rng.u64(0..n),
            KeyOrder::Shuffled => {
                let mut epoch = Rng::with_seed(self.seed ^ (index / n));
                shuffle(index % n, n, epoch.u64(..), epoch.u64(..) | 1)
            }
            KeyOrder::Hotspot => {
                let hot = n.div_ceil(5);
                if rng.u8(0..5) < 4 {
                    rng.u64(0..hot)
                } else {
                    rng.u64(hot..n)
                }
            }
            KeyOrder::Exponential => {
                let distance = -(-rng.f64()).ln_1p() * n as f64 / (100.0 * 20.0f64.ln());
                (distance as u64).min(n - 1)
            }
            KeyOrder::Zipfian | KeyOrder::Latest => {
                let rank = self.zipf_rank(&mut rng);
                if self.order == KeyOrder::Latest {
                    n - 1 - rank
                } else {
                    rank
                }
            }
        }
    }

    fn zipf_rank(self, rng: &mut Rng) -> u64 {
        let power = 1.0 - ZIPF_EXPONENT;
        loop {
            let area = rng.f64() * self.zipf_area;
            if area < 1.0 {
                return 0;
            }
            let x = (1.0 + (area - 1.0) * power).powf(1.0 / power);
            let rank = x as u64;
            if rank < self.count && rng.f64() < (x / (rank as f64 + 1.0)).powf(ZIPF_EXPONENT) {
                return rank;
            }
        }
    }
}

fn shuffle(mut index: u64, count: u64, salt: u64, multiplier: u64) -> u64 {
    let mask = u64::MAX >> (count - 1).leading_zeros();
    let shift = mask.count_ones().div_ceil(2);
    loop {
        index = (index ^ salt).wrapping_mul(multiplier) & mask;
        index ^= index >> shift;
        index = index.wrapping_mul(0x9e3779b97f4a7c15) & mask;
        if index < count {
            return index;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shuffled_passes_are_permutations() {
        for n in [1, 2, 3, 5, 16, 29, 1001] {
            let sampler = Sampler::new(KeyOrder::Shuffled, n, 321);
            for epoch in 0..3 {
                let mut pass: Vec<_> = (epoch * n..(epoch + 1) * n)
                    .map(|i| sampler.select(i, i * 3 + 2))
                    .collect();
                pass.sort_unstable();
                assert!(pass.into_iter().eq(0..n));
            }
        }
    }

    #[test]
    fn seeded_distributions_are_bounded_and_repeatable() {
        for (order, cutoff, expected) in [
            (KeyOrder::Hotspot, 200, 0.8),
            (KeyOrder::Exponential, 10, 0.95),
            (KeyOrder::Zipfian, 1, 0.13),
            (KeyOrder::Latest, 1, 0.13),
        ] {
            let sampler = Sampler::new(order, 1000, 7);
            let huge = Sampler::new(order, 1_000_000_000_000, 7);
            let mut hits = 0;
            for i in 0..50000 {
                let k = sampler.select(i, i);
                assert!(k < 1000 && huge.select(i, i) < huge.count);
                assert_eq!(k, Sampler::new(order, 1000, 7).select(i, i));
                let rank = if order == KeyOrder::Latest {
                    999 - k
                } else {
                    k
                };
                hits += u32::from(rank < cutoff);
            }
            assert!((hits as f64 / 50000.0 - expected).abs() < 0.01, "{hits}");
        }
    }
}
