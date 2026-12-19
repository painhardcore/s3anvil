use crate::{Dataset, Load, Mix, Op};
use anyhow::{Context, Result, ensure};
use aws_sdk_s3::{Client, primitives::ByteStream, types::BucketVersioningStatus};
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::task::JoinSet;

pub struct Pattern {
    operations: Vec<Op>,
    capacity: usize,
    seed_versions: u64,
}

impl Pattern {
    pub fn new(load: Load) -> Result<Self> {
        let mix = load.mix.unwrap_or(Mix {
            get: 45,
            stat: 30,
            put: 15,
            delete: 10,
            ..Default::default()
        });
        ensure!(mix.total() > 0, "mix weights sum to zero");
        ensure!(
            mix.list == 0 && mix.range == 0,
            "versioned mix supports get, stat, put and delete"
        );
        ensure!(
            mix.put >= mix.delete,
            "versioned mix requires at least as many PUTs as DELETEs"
        );
        let mut operations: Vec<_> = (0..mix.total()).map(|slot| mix.pick(slot)).collect();
        let mut lowest = 0;
        let mut balance = 0;
        let mut pivot = 0;
        for (index, op) in operations.iter().enumerate() {
            balance += match op {
                Op::Put => 1,
                Op::Delete => -1,
                _ => 0,
            };
            if balance < lowest {
                lowest = balance;
                pivot = index + 1;
            }
        }
        let length = operations.len();
        operations.rotate_left(pivot % length);
        Ok(Self {
            operations,
            capacity: usize::from(mix.put).max(64),
            seed_versions: load.seed_versions.map_or(1, u64::from),
        })
    }

    pub fn pick(&self, started: u64) -> Op {
        self.operations[(started % self.operations.len() as u64) as usize]
    }
}

struct Version {
    key_index: usize,
    generation: u64,
    id: String,
}

struct Key {
    index: u64,
    name: String,
    size: usize,
}

pub struct Worker {
    keys: Vec<Key>,
    seeded: Vec<Version>,
    recent: VecDeque<Version>,
    capacity: usize,
}

#[derive(Clone, Copy)]
pub enum Selection {
    Seed(usize),
    Recent(usize),
}

pub async fn prepare(
    client: &Client,
    dataset: Arc<Dataset>,
    keys: u64,
    workers: u64,
    partition: (u64, u64),
    pattern: &Pattern,
) -> Result<Vec<Worker>> {
    for bucket in dataset.buckets() {
        let reply = client.get_bucket_versioning().bucket(bucket).send().await?;
        ensure!(
            reply.status() == Some(&BucketVersioningStatus::Enabled),
            "versioned-mixed requires an enabled versioned bucket: {bucket}"
        );
    }
    let (shard, shards) = partition;
    let capacity = pattern.capacity;
    let seed_versions = pattern.seed_versions;
    let namespace = uuid::Uuid::new_v4();
    let mut tasks = JoinSet::new();
    for worker in 0..workers {
        let client = client.clone();
        let dataset = dataset.clone();
        tasks.spawn(async move {
            let mut initial = Vec::new();
            let mut seeded = Vec::new();
            for local in (worker..keys).step_by(workers as usize) {
                let index = local * shards + shard;
                let name = format!("{}.versions-{namespace}", dataset.key(index));
                let size = dataset.size_for(index);
                for seed in 0..seed_versions {
                    let generation = seed_generation(seed);
                    let reply = client
                        .put_object()
                        .bucket(dataset.bucket_for(index))
                        .key(&name)
                        .body(ByteStream::from(payload(&dataset, index, generation, size)))
                        .send()
                        .await
                        .with_context(|| format!("seed version of {name}"))?;
                    seeded.push(Version {
                        key_index: initial.len(),
                        generation,
                        id: version_id(reply.version_id())?,
                    });
                }
                initial.push(Key { index, name, size });
            }
            Ok::<_, anyhow::Error>((
                worker,
                Worker {
                    keys: initial,
                    seeded,
                    recent: VecDeque::new(),
                    capacity,
                },
            ))
        });
    }
    let mut prepared = Vec::new();
    while let Some(done) = tasks.join_next().await {
        prepared.push(done??);
    }
    prepared.sort_unstable_by_key(|(worker, _)| *worker);
    Ok(prepared.into_iter().map(|(_, worker)| worker).collect())
}

impl Worker {
    pub fn select(&self, op: Op, index: u64) -> Option<Selection> {
        if op == Op::Delete {
            return (!self.recent.is_empty()).then(|| {
                Selection::Recent(fastrand::Rng::with_seed(index).usize(0..self.recent.len()))
            });
        }
        let mut rng = fastrand::Rng::with_seed(index);
        let count = self.seeded.len() + if op == Op::Put { 0 } else { self.recent.len() };
        let slot = rng.usize(0..count);
        Some(if slot < self.seeded.len() {
            Selection::Seed(slot)
        } else {
            Selection::Recent(slot - self.seeded.len())
        })
    }

    fn version(&self, selection: Selection) -> &Version {
        match selection {
            Selection::Seed(index) => &self.seeded[index],
            Selection::Recent(index) => &self.recent[index],
        }
    }

    pub fn key_index(&self, selection: Selection) -> u64 {
        self.keys[self.version(selection).key_index].index
    }

    pub async fn request(
        &mut self,
        client: &Client,
        dataset: &Dataset,
        op: Op,
        selection: Option<Selection>,
        request_index: u64,
        size_only: bool,
    ) -> Result<u64> {
        let selection = selection.context("no prior PUT version is available for deletion")?;
        let version = self.version(selection);
        let key_index = version.key_index;
        let key = &self.keys[key_index];
        let bucket = dataset.bucket_for(key.index);
        match op {
            Op::Put => {
                let generation = put_generation(request_index);
                let reply = client
                    .put_object()
                    .bucket(bucket)
                    .key(&key.name)
                    .body(ByteStream::from(payload(
                        dataset, key.index, generation, key.size,
                    )))
                    .send()
                    .await?;
                let id = version_id(reply.version_id())?;
                if self.recent.len() == self.capacity {
                    self.recent.pop_front();
                }
                self.recent.push_back(Version {
                    key_index,
                    generation,
                    id,
                });
                Ok(key.size as u64)
            }
            Op::Get => {
                let reply = client
                    .get_object()
                    .bucket(bucket)
                    .key(&key.name)
                    .version_id(&version.id)
                    .send()
                    .await?;
                ensure!(
                    reply.version_id() == Some(version.id.as_str()),
                    "wrong GET version"
                );
                ensure!(
                    reply.content_length() == Some(key.size as i64),
                    "wrong GET size"
                );
                let expected =
                    (!size_only).then(|| payload(dataset, key.index, version.generation, key.size));
                let mut body = reply.body;
                let mut read = 0usize;
                while let Some(chunk) = body.try_next().await? {
                    let end = read
                        .checked_add(chunk.len())
                        .context("versioned read byte count overflow")?;
                    ensure!(
                        end <= key.size
                            && expected
                                .as_ref()
                                .is_none_or(|bytes| bytes[read..end] == chunk[..]),
                        "version payload mismatch at byte {read}"
                    );
                    read = end;
                }
                ensure!(read == key.size, "truncated version body");
                Ok(read as u64)
            }
            Op::Stat => {
                let reply = client
                    .head_object()
                    .bucket(bucket)
                    .key(&key.name)
                    .version_id(&version.id)
                    .send()
                    .await?;
                ensure!(
                    reply.version_id() == Some(version.id.as_str()),
                    "wrong HEAD version"
                );
                ensure!(
                    reply.content_length() == Some(key.size as i64),
                    "wrong HEAD size"
                );
                Ok(0)
            }
            Op::Delete => {
                client
                    .delete_object()
                    .bucket(bucket)
                    .key(&key.name)
                    .version_id(&version.id)
                    .send()
                    .await?;
                let Selection::Recent(index) = selection else {
                    unreachable!()
                };
                self.recent.swap_remove_back(index);
                Ok(0)
            }
            _ => unreachable!(),
        }
    }
}

fn seed_generation(seed: u64) -> u64 {
    seed.wrapping_neg()
}

fn put_generation(request_index: u64) -> u64 {
    request_index.wrapping_add(1)
}

fn payload(dataset: &Dataset, index: u64, generation: u64, size: usize) -> Vec<u8> {
    let mut bytes = vec![0; size];
    dataset.randomize_payload(
        dataset.seed ^ index ^ generation.rotate_left(32),
        &mut bytes,
    );
    bytes
}

fn version_id(id: Option<&str>) -> Result<String> {
    id.filter(|id| !id.is_empty() && *id != "null")
        .map(str::to_owned)
        .context("server did not return a version ID")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seeded_and_benchmark_puts_use_distinct_generations() {
        let last_seed = seed_generation(u64::from(u16::MAX) - 1);
        assert_eq!(seed_generation(0), 0);
        assert_eq!(put_generation(0), 1);
        assert!(put_generation(u64::from(u32::MAX)) < last_seed);
    }

    #[test]
    fn versioned_cycles_supply_puts_before_deletes() -> Result<()> {
        let pattern = Pattern::new(Load {
            mix: Some("get=2,stat=1,put=37,delete=37".parse()?),
            ..Default::default()
        })?;
        let mut available = 0;
        for index in 0..154 {
            match pattern.pick(index) {
                Op::Put => available += 1,
                Op::Delete => {
                    assert!(available > 0);
                    available -= 1;
                }
                _ => {}
            }
        }
        assert_eq!(available, 0);
        Ok(())
    }
}
