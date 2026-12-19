use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt::Write, str::FromStr};

#[derive(Clone, Deserialize, Serialize)]
#[serde(try_from = "String", into = "String")]
pub(crate) enum Sizes {
    Weighted(Vec<(usize, u64)>),
    Ranges(Vec<(usize, u64)>),
    Cosbench(crate::cosbench::ObjectSizes),
}

impl Sizes {
    pub fn equally_weighted(sizes: std::ops::RangeInclusive<usize>, step: usize) -> Self {
        Self::Weighted(
            sizes
                .step_by(step)
                .enumerate()
                .map(|(index, size)| (size, index as u64 + 1))
                .collect(),
        )
    }

    pub fn minimum(&self) -> usize {
        match self {
            Self::Weighted(bands) => bands[0].0,
            Self::Ranges(bands) => bands
                .iter()
                .take_while(|b| b.1 == 0)
                .last()
                .map_or(0, |b| b.0),
            Self::Cosbench(s) => s.minimum,
        }
    }

    pub fn maximum(&self) -> usize {
        match self {
            Self::Weighted(bands) => bands.last().unwrap().0,
            Self::Ranges(bands) => bands.last().unwrap().0.saturating_sub(1),
            Self::Cosbench(s) => s.maximum,
        }
    }

    pub fn sample(&self, seed: u64, index: u64) -> usize {
        let bands = match self {
            Self::Weighted(bands) | Self::Ranges(bands) => bands,
            Self::Cosbench(s) => return s.sample(seed, index),
        };
        let total = bands.last().unwrap().1;
        let mut rng = fastrand::Rng::with_seed(seed);
        let ticket = rng.u64(0..total);
        let i = bands.partition_point(|&(_, end)| end <= ticket);
        let upper = bands[i].0;
        if matches!(self, Self::Ranges(_)) && upper > 0 {
            let lower = if i == 0 { 0 } else { bands[i - 1].0 };
            rng.usize(lower..upper)
        } else {
            upper
        }
    }
}

impl FromStr for Sizes {
    type Err = anyhow::Error;

    fn from_str(spec: &str) -> Result<Self> {
        if spec.starts_with("s(") || spec.starts_with("h(") {
            return Ok(Self::Cosbench(crate::cosbench::ObjectSizes::from_pattern(
                spec,
            )?));
        }
        let ranges = spec.starts_with("ranges:");
        let spec = spec.strip_prefix("ranges:").unwrap_or(spec);
        let mut sizes = BTreeMap::new();
        for pair in spec.split(',') {
            let (size, weight) = pair
                .trim()
                .split_once(':')
                .context("expected SIZE:WEIGHT")?;
            let size = size.parse::<usize>().context("invalid object size")?;
            let weight = weight.parse::<u64>().context("invalid size weight")?;
            ensure!(ranges || weight > 0, "size weights must be positive");
            ensure!(sizes.insert(size, weight).is_none(), "repeated size {size}");
        }
        while sizes.last_key_value().is_some_and(|(_, w)| *w == 0) {
            sizes.pop_last();
        }
        ensure!(
            !sizes.is_empty(),
            "at least one size weight must be positive"
        );
        let mut total = 0u64;
        let bands = sizes
            .into_iter()
            .map(|(size, weight)| {
                total = total
                    .checked_add(weight)
                    .context("size weights exceed u64")?;
                Ok((size, total))
            })
            .collect::<Result<_>>()?;
        Ok(if ranges {
            Self::Ranges(bands)
        } else {
            Self::Weighted(bands)
        })
    }
}

impl TryFrom<String> for Sizes {
    type Error = anyhow::Error;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

impl From<Sizes> for String {
    fn from(sizes: Sizes) -> String {
        let (mut value, bands) = match sizes {
            Sizes::Weighted(bands) => (String::new(), bands),
            Sizes::Ranges(bands) => ("ranges:".to_owned(), bands),
            Sizes::Cosbench(s) => return s.pattern(),
        };
        let mut previous = 0;
        for (i, (size, total)) in bands.into_iter().enumerate() {
            if i > 0 {
                value.push(',');
            }
            write!(value, "{size}:{}", total - previous).unwrap();
            previous = total;
        }
        value
    }
}

pub fn random_size(rng: &mut fastrand::Rng, maximum: usize) -> usize {
    random_size_between(rng, 0, maximum)
}

pub fn random_size_between(rng: &mut fastrand::Rng, minimum: usize, maximum: usize) -> usize {
    if minimum == maximum {
        return maximum;
    }
    if (minimum == 0 && maximum <= 256) || maximum - minimum < 10 {
        return rng.usize(minimum + 1..=maximum);
    }
    let top = ((maximum - 1) as f64).log2();
    let base = if minimum == 0 {
        (top - 8.0).max(7.0)
    } else {
        ((minimum - 1).max(1) as f64).log2()
    };
    let sample = rng.f64();
    let exponent = sample * (top - base);
    let value = if exponent <= 1.0 {
        minimum as f64 + sample * (base + 1.0).exp2()
    } else {
        (base + exponent).exp2()
    };
    (1 + value as usize).min(maximum)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seeded_sizes_stay_in_bounds_and_cover_multiple_octaves() {
        let mut a = fastrand::Rng::with_seed(41);
        let mut b = a.clone();
        let mut bands = [0; 8];
        for _ in 0..10000 {
            for max in [1, 10, 128, 256, 257, 4096, 65536] {
                let size = random_size(&mut a, max);
                assert_eq!(size, random_size(&mut b, max));
                assert!((1..=max).contains(&size));
                if max == 65536 {
                    bands[size.ilog2().saturating_sub(8).min(7) as usize] += 1;
                }
            }
        }
        assert!(bands.iter().all(|n| (1000..1500).contains(n)));
    }

    #[test]
    fn warp_bands_use_exclusive_upper_bounds_and_preserve_gaps() {
        let sizes: Sizes = "ranges:20:3, 10:1,12:0,5:0,30:0".parse().unwrap();
        assert_eq!((sizes.minimum(), sizes.maximum()), (5, 19));
        let encoded = String::from(sizes.clone());
        assert_eq!(encoded, "ranges:5:0,10:1,12:0,20:3");
        let restored: Sizes = encoded.parse().unwrap();
        let mut counts = [0; 20];
        for n in 0..10000 {
            let size = sizes.sample(n, n);
            assert_eq!(size, restored.sample(n, n));
            counts[size] += 1;
        }
        assert_eq!(&counts[..5], &[0; 5]);
        assert_eq!(&counts[10..12], &[0; 2]);
        assert!(counts[5..10].iter().all(|n| (400..600).contains(n)));
        assert!(counts[12..].iter().all(|n| (800..1100).contains(n)));
        let zero: Sizes = "ranges:0:1".parse().unwrap();
        assert_eq!(zero.sample(1, 0), 0);
        for invalid in [
            "10:0",
            "ranges:10:0",
            "ranges:2:1,2:2",
            "ranges:1:18446744073709551615,2:1",
        ] {
            assert!(invalid.parse::<Sizes>().is_err());
        }
    }
}
