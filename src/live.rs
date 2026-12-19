use crate::{Dataset, Load, Op};
use anyhow::{Context, Result, ensure};
use aws_sdk_s3::{Client, error::SdkError, operation::head_object::HeadObjectError};
use std::collections::HashMap;

pub fn share(total: u64, shard: u64, shards: u64) -> u64 {
    total / shards + u64::from(shard < total % shards)
}

pub fn validate(load: Load, objects: u64, limit: u64, shards: u64) -> Result<()> {
    ensure!(
        (1..=4096).contains(&shards) && shards <= objects,
        "invalid live pool partition"
    );
    ensure!(
        limit >= objects,
        "live key budget is smaller than the initial dataset"
    );
    let mix = load.mixed_weights();
    ensure!(mix.total() > 0, "mix weights sum to zero");
    ensure!(
        (mix.list == 0 || load.ycsb == Some(crate::ycsb::Profile::E)) && mix.range == 0,
        "live keys support get, stat, put and delete"
    );
    let Some(count) = load.scheduled(objects)? else {
        ensure!(
            mix.put >= mix.delete,
            "timed live mix deletes more keys than it creates"
        );
        ensure!(
            mix.put == 0 || limit - objects >= shards,
            "live key budget needs room for PUT on each shard"
        );
        return Ok(());
    };
    let mut previous = None;
    for shard in 0..shards {
        let initial = share(objects, shard, shards);
        let capacity = share(limit, shard, shards);
        let requests = share(count, shard, shards);
        if previous == Some((initial, capacity, requests)) {
            continue;
        }
        previous = Some((initial, capacity, requests));
        let full = requests / mix.total();
        let delta = i128::from(mix.put) - i128::from(mix.delete);
        let last_full = full.saturating_sub(1);
        for cycle in [0, last_full, full] {
            let mut keys = i128::from(initial) + i128::from(cycle) * delta;
            let length = (requests - cycle * mix.total()).min(mix.total());
            for index in 0..length {
                let op = load
                    .sequence
                    .map_or_else(|| mix.pick(index), |seq| seq.pick(index));
                ensure!(
                    op == Op::Put || keys > 0,
                    "live pool would be empty on shard {shard}"
                );
                match op {
                    Op::Put => keys += 1,
                    Op::Delete => keys -= 1,
                    _ => {}
                }
                ensure!(
                    keys <= i128::from(capacity),
                    "live key budget would be exceeded on shard {shard}"
                );
            }
        }
    }
    Ok(())
}

pub async fn confirm_mutation(client: &Client, d: &Dataset, op: Op, key: u64) -> Result<()> {
    match op {
        Op::Put => {
            crate::engine::single_request(client, d, Op::Get, key, None).await?;
            Ok(())
        }
        Op::Delete => match crate::engine::single_request(client, d, Op::Stat, key, None).await {
            Err(error)
                if error
                    .downcast_ref::<SdkError<HeadObjectError>>()
                    .and_then(|e| e.raw_response())
                    .is_some_and(|r| r.status().as_u16() == 404) =>
            {
                Ok(())
            }
            Err(error) => Err(error),
            Ok(_) => anyhow::bail!("deleted key is still visible"),
        },
        _ => unreachable!("only mutations need confirmation"),
    }
}

pub struct Pool {
    keys: Vec<u64>,
    readers: HashMap<u64, usize>,
    available: u64,
    order: crate::KeyOrder,
}

impl Pool {
    pub fn new(
        objects: u64,
        limit: u64,
        shard: u64,
        shards: u64,
        order: crate::KeyOrder,
    ) -> Result<Self> {
        let capacity = share(limit, shard, shards);
        let mut keys = Vec::new();
        keys.try_reserve_exact(capacity.try_into()?)
            .context("allocate live key pool")?;
        keys.extend((shard..objects).step_by(shards as usize));
        Ok(Self {
            order,
            available: capacity - keys.len() as u64,
            keys,
            readers: HashMap::new(),
        })
    }

    pub fn reserve(&mut self, op: Op, seed: u64, new_key: u64) -> Result<u64> {
        if op == Op::Put {
            self.available = self
                .available
                .checked_sub(1)
                .context("live key budget exhausted")?;
            return Ok(new_key);
        }
        ensure!(!self.keys.is_empty(), "live key pool exhausted");
        let start = if self.order == crate::KeyOrder::Random {
            fastrand::Rng::with_seed(seed).usize(0..self.keys.len())
        } else {
            crate::keys::Sampler::new(self.order, self.keys.len() as u64, seed).select(0, 0)
                as usize
        };
        if op == Op::Delete {
            let slot = (start..self.keys.len())
                .chain(0..start)
                .find(|&i| !self.readers.contains_key(&self.keys[i]))
                .context("all live keys have active readers")?;
            return Ok(self.keys.swap_remove(slot));
        }
        let key = self.keys[start];
        *self.readers.entry(key).or_default() += 1;
        Ok(key)
    }

    pub fn finish(&mut self, op: Op, key: u64, confirmed: bool) {
        match op {
            Op::Put if confirmed => self.keys.push(key),
            Op::Delete if confirmed => self.available += 1,
            Op::Put | Op::Delete => {}
            _ => {
                let count = self.readers.get_mut(&key).expect("reserved live reader");
                *count -= 1;
                if *count == 0 {
                    self.readers.remove(&key);
                }
            }
        }
    }

    pub async fn verify(mut self, client: &Client, dataset: &Dataset) -> Result<()> {
        self.keys.sort_unstable();
        let mut seen = vec![false; self.keys.len()];
        let phase = dataset.write_phase.context("missing live pool phase")?;
        let prefix = format!("{}writes/{phase}/", dataset.prefix());
        for bucket in dataset.buckets() {
            let mut next = None;
            loop {
                let page = client
                    .list_objects_v2()
                    .bucket(bucket)
                    .prefix(&prefix)
                    .set_continuation_token(next.clone())
                    .send()
                    .await?;
                for object in page.contents() {
                    let key = object.key().context("missing live key")?;
                    let n = dataset.key_index(key)?;
                    let i = self
                        .keys
                        .binary_search(&n)
                        .ok()
                        .with_context(|| format!("unexpected live key {bucket}/{key}"))?;
                    ensure!(
                        !seen[i]
                            && dataset.bucket_for(n) == bucket
                            && dataset.key(n) == key
                            && object.size() == Some(dataset.size_for(n) as i64),
                        "invalid live object {bucket}/{key}"
                    );
                    seen[i] = true;
                }
                if page.is_truncated() != Some(true) {
                    break;
                }
                let token = page
                    .next_continuation_token()
                    .context("missing live pool continuation token")?;
                ensure!(
                    !page.contents().is_empty() && next.as_deref() != Some(token),
                    "live pool listing did not advance"
                );
                next = Some(token.to_owned());
            }
        }
        if let Some(i) = seen.iter().position(|found| !found) {
            anyhow::bail!("missing live key {}", dataset.key(self.keys[i]));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_successful_writes_publish_and_deleted_keys_stay_reserved() -> Result<()> {
        let mut pool = Pool::new(1, 3, 0, 1, crate::KeyOrder::Random)?;
        assert_eq!(pool.reserve(Op::Put, 0, 1)?, 1);
        assert_eq!(pool.reserve(Op::Delete, 1, 0)?, 0);
        assert!(pool.reserve(Op::Get, 2, 0).is_err());
        pool.finish(Op::Put, 1, false);
        pool.finish(Op::Delete, 0, false);
        assert!(pool.reserve(Op::Stat, 3, 0).is_err());
        assert_eq!(pool.reserve(Op::Put, 4, 2)?, 2);
        pool.finish(Op::Put, 2, true);
        assert_eq!(pool.reserve(Op::Get, 5, 0)?, 2);
        assert!(pool.reserve(Op::Put, 6, 3).is_err());
        Ok(())
    }

    #[test]
    fn concurrent_reads_block_deletion_until_both_finish() -> Result<()> {
        let mut pool = Pool::new(1, 1, 0, 1, crate::KeyOrder::Random)?;
        assert_eq!(pool.reserve(Op::Get, 1, 0)?, 0);
        assert_eq!(pool.reserve(Op::Stat, 2, 0)?, 0);
        pool.finish(Op::Stat, 0, true);
        assert!(pool.reserve(Op::Delete, 3, 0).is_err());
        pool.finish(Op::Get, 0, false);
        assert_eq!(pool.reserve(Op::Delete, 4, 0)?, 0);
        assert!(pool.reserve(Op::Put, 5, 1).is_err());
        pool.finish(Op::Delete, 0, true);
        assert_eq!(pool.reserve(Op::Put, 6, 1)?, 1);
        Ok(())
    }

    #[test]
    fn latest_ranks_successful_inserts_by_publication_time() -> Result<()> {
        let mut pool = Pool::new(100, 103, 0, 1, crate::KeyOrder::Latest)?;
        for key in [101, 100, 102] {
            pool.reserve(Op::Put, 0, key)?;
        }
        pool.finish(Op::Put, 101, true);
        pool.finish(Op::Put, 100, true);
        pool.finish(Op::Put, 102, false);
        let mut counts = [0; 103];
        for seed in 0..10000 {
            let key = pool.reserve(Op::Get, seed, 0)?;
            counts[key as usize] += 1;
            pool.finish(Op::Get, key, true);
        }
        assert_eq!(counts[102], 0);
        assert!(counts[100] > counts[101] && counts[101] > counts[0]);
        Ok(())
    }

    #[test]
    fn capacity_accounts_for_shard_remainders_and_long_runs() -> Result<()> {
        let mut load = Load {
            requests: Some(200),
            mix: Some("get=9,put=1".parse()?),
            ..Load::default()
        };
        validate(load, 9, 29, 2)?;
        assert!(validate(load, 9, 28, 2).is_err());
        load.requests = Some(u64::MAX);
        assert!(validate(load, 9, 100, 2).is_err());
        load.mix = Some("put=1,delete=1".parse()?);
        validate(load, 9, 11, 2)
    }
}
