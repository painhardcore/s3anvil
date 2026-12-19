use crate::{Dataset, Load, Op};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub(super) struct Selector {
    pattern: String,
    sequential: bool,
    bands: Vec<(u64, u64, u64)>,
}

impl TryFrom<String> for Selector {
    type Error = anyhow::Error;

    fn try_from(pattern: String) -> Result<Self> {
        let (kind, values) = pattern
            .strip_suffix(')')
            .and_then(|s| s.split_once('('))
            .context("invalid COSBench selector")?;
        let mut bands = Vec::new();
        match kind {
            "c" => {
                let value = values.trim().parse()?;
                bands.push((value, value, 1));
            }
            "u" | "s" => {
                let (lo, hi) = values
                    .split_once(',')
                    .context("COSBench range needs two bounds")?;
                bands.push((lo.trim().parse()?, hi.trim().parse()?, 1));
            }
            "h" => {
                for band in values.split(',') {
                    let mut fields = band.split('|').map(str::trim);
                    let lo = fields.next().unwrap().parse()?;
                    let hi = match fields
                        .next()
                        .context("missing COSBench histogram upper bound")?
                    {
                        "" => i32::MAX as u64,
                        value => value.parse()?,
                    };
                    let weight = fields
                        .next()
                        .context("missing COSBench histogram weight")?
                        .parse()?;
                    ensure!(
                        fields.next().is_none() && weight > 0,
                        "invalid COSBench histogram band"
                    );
                    bands.push((lo, hi, weight));
                }
                bands.sort_by_key(|band| band.0);
                let mut total = 0u64;
                for (_, _, weight) in &mut bands {
                    total = total
                        .checked_add(*weight)
                        .filter(|n| *n <= i32::MAX as u64)
                        .context("COSBench histogram weight overflow")?;
                    *weight = total;
                }
            }
            _ => bail!("unsupported COSBench measurement selector"),
        }
        ensure!(
            bands.iter().all(|&(lo, hi, _)| lo <= hi
                && hi < u64::MAX
                && (!matches!(kind, "s" | "h") || lo > 0 && hi <= i32::MAX as u64)),
            "invalid COSBench selector bounds"
        );
        Ok(Self {
            sequential: kind == "s",
            pattern,
            bands,
        })
    }
}

impl From<Selector> for String {
    fn from(selector: Selector) -> Self {
        selector.pattern
    }
}

impl Selector {
    pub(super) fn bounds(&self) -> (u64, u64) {
        (
            self.bands[0].0,
            self.bands.iter().map(|b| b.1).max().unwrap(),
        )
    }

    pub(super) fn custom(&self) -> bool {
        self.sequential || self.pattern.starts_with("h(")
    }

    pub(super) fn pick(&self, ordinal: u64, rng: &mut fastrand::Rng) -> u64 {
        if self.sequential {
            let (lo, hi, _) = self.bands[0];
            return lo + ordinal % (hi - lo + 1);
        }
        let ticket = rng.u64(0..self.bands.last().unwrap().2);
        // COSBench HistogramIntGenerator uses an inclusive cumulative upper bound.
        let (lo, hi, _) = self.bands[self.bands.partition_point(|band| band.2 < ticket)];
        rng.u64(lo..=hi)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Target {
    pub containers: Selector,
    pub objects: Option<Selector>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct Group {
    #[serde(default)]
    pub(crate) rampup: u64,
    #[serde(default)]
    pub(crate) rampdown: u64,
    pub(super) container_base: u64,
    pub(super) object_base: u64,
    pub(super) read: Option<Target>,
    pub(super) write: Option<Target>,
    pub(super) list: Option<Target>,
    pub(super) delete: Option<Target>,
}

impl Group {
    pub(crate) fn has_ramps(&self) -> bool {
        self.rampup > 0 || self.rampdown > 0
    }

    pub(super) fn custom(&self) -> bool {
        self.has_ramps()
            || self.list.is_some()
            || self.delete.is_some()
            || [&self.read, &self.write]
                .into_iter()
                .flatten()
                .any(|t| t.containers.custom() || t.objects.as_ref().is_some_and(Selector::custom))
    }

    pub(crate) fn resolve(d: &Dataset, op: Op, load: Load) -> Result<Option<&Self>> {
        let Some(index) = load.cosbench_group else {
            return Ok(None);
        };
        let group = d
            .cosbench_groups
            .get(index)
            .context("unknown COSBench workgroup")?;
        let buckets = d.bucket_count() as u64;
        let mix = load.mixed_weights();
        ensure!(
            !group.has_ramps()
                || load.duration_s.is_some() && group.rampup <= 86400 && group.rampdown <= 86400,
            "COSBench rampup and rampdown require runtime and at most 86400 seconds each"
        );
        let expected = Load {
            cosbench_group: Some(index),
            mix: Some(mix),
            pause_s: load.pause_s,
            duration_s: load.duration_s,
            requests: load.requests,
            ..Load::default()
        };
        ensure!(
            op == Op::Mixed
                && d.managed_buckets
                && load == expected
                && mix.stat == 0
                && mix.range == 0,
            "invalid COSBench workgroup"
        );
        for (target, weight, listing) in [
            (&group.read, mix.get, false),
            (&group.write, mix.put, false),
            (&group.list, mix.list, true),
            (&group.delete, mix.delete, false),
        ] {
            ensure!(
                target.is_some() == (weight > 0),
                "COSBench operation scope mismatch"
            );
            if let Some(target) = target {
                let (lo, hi) = target.containers.bounds();
                ensure!(
                    lo >= group.container_base && hi - group.container_base < buckets,
                    "invalid COSBench container scope"
                );
                let Some(objects) = &target.objects else {
                    ensure!(listing, "missing COSBench object scope");
                    continue;
                };
                let (lo, hi) = objects.bounds();
                ensure!(
                    lo >= group.object_base && hi - group.object_base < d.objects / buckets,
                    "invalid COSBench object scope"
                );
            }
        }
        Ok(Some(group))
    }

    pub(crate) fn list_bucket(&self) -> bool {
        self.list.as_ref().is_some_and(|t| t.objects.is_none())
    }
}

pub(crate) struct Picker {
    pub group: Group,
    buckets: u64,
    cursors: [AtomicU64; 4],
}

impl Picker {
    pub(crate) fn new(group: &Group, buckets: usize) -> Self {
        Self {
            group: group.clone(),
            buckets: buckets as u64,
            cursors: Default::default(),
        }
    }

    pub(crate) fn pick(&self, op: Op, seed: u64) -> u64 {
        let (target, slot) = match op {
            Op::Get => (&self.group.read, 0),
            Op::Put => (&self.group.write, 1),
            Op::List => (&self.group.list, 2),
            Op::Delete => (&self.group.delete, 3),
            _ => unreachable!("validated COSBench operation"),
        };
        let target = target.as_ref().unwrap();
        let ordinal = self.cursors[slot].fetch_add(1, Ordering::Relaxed);
        let mut rng = fastrand::Rng::with_seed(seed);
        let bucket = target.containers.pick(ordinal, &mut rng) - self.group.container_base;
        let object = target.objects.as_ref().map_or(0, |objects| {
            objects.pick(ordinal, &mut rng) - self.group.object_base
        });
        object * self.buckets + bucket
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sequential_wraps_and_histograms_match_inclusive_java_cutoffs() {
        let seq = Selector::try_from("s(3,5)".to_owned()).unwrap();
        let mut rng = fastrand::Rng::with_seed(19);
        assert_eq!(
            (0..5).map(|i| seq.pick(i, &mut rng)).collect::<Vec<_>>(),
            [3, 4, 5, 3, 4]
        );
        let hist = Selector::try_from("h(8|9|3,1|1|1)".to_owned()).unwrap();
        assert_eq!(hist.bounds(), (1, 9));
        let mut counts = [0; 10];
        for i in 0..10000 {
            counts[hist.pick(i, &mut rng) as usize] += 1;
        }
        assert!((4800..5200).contains(&counts[1]));
        assert_eq!(counts[1] + counts[8] + counts[9], 10000);
        for bad in [
            "s(0,2)",
            "s(3,2)",
            "h()",
            "h(1|2|0)",
            "h(1|2|1,2|3|2147483647)",
        ] {
            assert!(Selector::try_from(bad.to_owned()).is_err());
        }
    }
}
