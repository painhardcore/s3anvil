use crate::Dataset;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};

#[derive(Clone, Copy, PartialEq, Deserialize, Serialize)]
#[serde(try_from = "String", into = "String")]
pub struct Scope {
    first: u64,
    last: u64,
    buckets: Option<(u16, u16)>,
}

impl Scope {
    pub(crate) fn keys(self, dataset: &Dataset, partition: (u64, u64)) -> Result<Keys> {
        let (shard, shards) = partition;
        let buckets = dataset.bucket_count() as u64;
        ensure!(self.last < dataset.objects, "key scope exceeds the dataset");
        let available = (shard + shards - self.first % shards) % shards;
        let start = self
            .first
            .checked_add(available)
            .filter(|start| *start <= self.last)
            .with_context(|| format!("key scope has no keys on shard {shard}"))?;
        let span = (self.last - start) / shards + 1;
        let Some((first, last)) = self.buckets else {
            return Ok(Keys {
                start,
                shards,
                period: 1,
                offsets: vec![0],
                span,
            });
        };
        ensure!(
            u64::from(last) < buckets,
            "bucket scope exceeds the dataset"
        );
        let period = (1..=buckets)
            .find(|length| (length * shards).is_multiple_of(buckets))
            .unwrap();
        let offsets: Vec<_> = (0..period)
            .filter(|offset| {
                let bucket = (start % buckets + offset * shards) % buckets;
                (u64::from(first)..=u64::from(last)).contains(&bucket)
            })
            .collect();
        let selected = span / period * offsets.len() as u64
            + offsets.partition_point(|offset| *offset < span % period) as u64;
        ensure!(
            selected > 0,
            "key scope has no keys on shard {shard} in its bucket range"
        );
        Ok(Keys {
            start,
            shards,
            period,
            offsets,
            span: selected,
        })
    }
}

pub struct Keys {
    start: u64,
    shards: u64,
    period: u64,
    offsets: Vec<u64>,
    span: u64,
}

impl Keys {
    pub fn sample(&self, seed: u64) -> u64 {
        let rank = fastrand::Rng::with_seed(seed).u64(0..self.span);
        let cycle = self.offsets.len() as u64;
        let local = rank / cycle * self.period + self.offsets[(rank % cycle) as usize];
        self.start + local * self.shards
    }
}

impl FromStr for Scope {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        let (keys, buckets) = match value.split_once('@') {
            Some((keys, buckets)) => (keys, Some(bounds(buckets)?)),
            None => (value, None),
        };
        let (first, last) = bounds(keys)?;
        Ok(Self {
            first,
            last,
            buckets,
        })
    }
}

fn bounds<T: FromStr + Ord>(value: &str) -> Result<(T, T)> {
    let (first, last) = value.split_once('-').context("expected FIRST-LAST")?;
    let first = first.parse().ok().context("invalid scope start")?;
    let last = last.parse().ok().context("invalid scope end")?;
    ensure!(first <= last, "scope start must be at most its end");
    Ok((first, last))
}

impl TryFrom<String> for Scope {
    type Error = anyhow::Error;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

impl From<Scope> for String {
    fn from(value: Scope) -> Self {
        value.to_string()
    }
}

impl fmt::Display for Scope {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "{}-{}", self.first, self.last)?;
        if let Some((first, last)) = self.buckets {
            write!(out, "@{first}-{last}")?;
        }
        Ok(())
    }
}
