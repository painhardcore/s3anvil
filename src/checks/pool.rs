use super::{Generation, Probe, observed_generation, stamped_body, verify_read};
use crate::{Dataset, Op, STOP, diagnostic, engine, init_run, open, save};
use anyhow::{Context, Result, ensure};
use aws_sdk_s3::{
    Client,
    operation::{get_object::GetObjectOutput, head_object::HeadObjectOutput},
};
use futures_util::future::join_all;
use std::{collections::BTreeMap, path::PathBuf};

#[derive(clap::Args)]
pub struct Args {
    template: PathBuf,
    #[arg(long, default_value_t=16,value_parser=clap::value_parser!(u16).range(1..=4096))]
    keys: u16,
    #[arg(long, default_value_t=10,value_parser=clap::value_parser!(u32).range(1..))]
    rounds: u32,
    #[arg(long, default_value_t = 4)]
    concurrency: usize,
    #[arg(long)]
    seed: Option<u64>,
    /// Weight for isolated PUT, overwrite and DELETE cycles with a LIST after each step.
    #[arg(long, default_value_t = 0)]
    list_weight: u16,
}

enum Outcome {
    Write(Generation),
    Read(Box<GetObjectOutput>),
    Head(Box<HeadObjectOutput>),
    Listed,
}

struct Pool<'a> {
    d: &'a Dataset,
    clients: Vec<Client>,
    writers: usize,
}

impl Pool<'_> {
    fn probe(&self, key: usize, node: usize) -> Probe<'_> {
        Probe {
            writer: &self.clients[node],
            reader: &self.clients[node],
            bucket: self.d.bucket_for(key as u64),
            key: self.d.key(key as u64),
        }
    }

    async fn operation(
        &self,
        op: Op,
        key: usize,
        node: usize,
        index: u64,
    ) -> Result<(usize, Outcome)> {
        let probe = self.probe(key, node);
        let result = match op {
            Op::Put => {
                let id = format!("{key}-{index}");
                let body = stamped_body(&id, index as u8, self.d.size_for(key as u64));
                Outcome::Write(probe.write(id, body).await?)
            }
            Op::Get => Outcome::Read(Box::new(probe.get().await?)),
            Op::Stat => Outcome::Head(Box::new(probe.head().await?)),
            Op::List => {
                let probe = Probe {
                    key: format!("{}list={index:016x}", self.d.prefix()),
                    reader: &self.clients[(node + 1) % self.clients.len()],
                    ..probe
                };
                for step in 1..=2 {
                    let id = format!("list-{index}-{step}");
                    let body = stamped_body(&id, step, self.d.size_for(key as u64));
                    let generation = probe.write(id, body).await?;
                    probe.listing(Some(&generation)).await?;
                }
                probe.delete().await?;
                probe.listing(None).await?;
                Outcome::Listed
            }
            _ => unreachable!(),
        };
        Ok((key, result))
    }

    async fn reconcile(&self, key: usize, candidates: &[Generation]) -> Result<Generation> {
        let settled = self.probe(key, 0).settled(candidates).await?;
        for node in 1..self.clients.len() {
            self.probe(key, node)
                .settled(std::slice::from_ref(&settled))
                .await
                .with_context(|| format!("inconsistent key {key} at endpoint {node}"))?;
        }
        Ok(settled)
    }

    async fn exercise(&self, args: &Args, counts: &mut BTreeMap<Op, u64>) -> Result<()> {
        let mut rng = fastrand::Rng::with_seed(self.d.seed);
        let mut states = Vec::new();
        for key in 0..usize::from(args.keys) {
            ensure!(!*STOP.borrow(), crate::scenario::Interrupted);
            let id = format!("{key}-0");
            let body = stamped_body(&id, 0, self.d.size_for(key as u64));
            let version = self.probe(key, key % self.writers).write(id, body).await?;
            states.push(vec![self.reconcile(key, &[version]).await?]);
        }
        let mut index = 0u64;
        for round in 0..args.rounds {
            ensure!(!*STOP.borrow(), crate::scenario::Interrupted);
            let mut work = Vec::new();
            for _ in 0..args.concurrency {
                index += 1;
                let op = match rng.u32(0..100 + u32::from(args.list_weight)) {
                    0..40 => Op::Put,
                    40..85 => Op::Get,
                    85..100 => Op::Stat,
                    _ => Op::List,
                };
                let limit = if matches!(op, Op::Put | Op::List) {
                    self.writers
                } else {
                    self.clients.len()
                };
                let key = rng.usize(0..states.len());
                let node = rng.usize(0..limit);
                work.push(self.operation(op, key, node, index));
                *counts.entry(op).or_default() += 1;
            }
            let mut reads = Vec::new();
            for result in join_all(work).await {
                let (key, outcome) = result.with_context(|| format!("atomic round {round}"))?;
                match outcome {
                    Outcome::Write(version) => states[key].push(version),
                    Outcome::Listed => {}
                    other => reads.push((key, other)),
                }
            }
            for (key, outcome) in reads {
                let candidates = &states[key];
                match outcome {
                    Outcome::Read(response) => verify_read(*response, candidates).await?,
                    Outcome::Head(response) => {
                        observed_generation(
                            candidates,
                            response.metadata(),
                            response.e_tag(),
                            response.content_length(),
                        )
                        .with_context(|| format!("torn HEAD for key {key} in round {round}"))?;
                    }
                    Outcome::Write(_) | Outcome::Listed => unreachable!(),
                }
            }
            for (key, candidates) in states.iter_mut().enumerate() {
                if candidates.len() > 1 || round + 1 == args.rounds {
                    let settled = self
                        .reconcile(key, &candidates[usize::from(candidates.len() > 1)..])
                        .await?;
                    candidates.clear();
                    candidates.push(settled);
                }
            }
        }
        for key in 0..states.len() {
            let probe = self.probe(key, key % self.writers);
            probe.delete().await?;
            for node in 0..self.clients.len() {
                self.probe(key, node)
                    .listing(None)
                    .await
                    .with_context(|| format!("list after delete on endpoint {node}"))?;
            }
        }
        Ok(())
    }
}

pub async fn run(args: Args) -> Result<()> {
    let _stop = STOP.subscribe();
    let mut d = open(&args.template)?;
    Op::Atomic.validate_dataset(&d)?;
    ensure!(
        !d.managed_buckets
            && !d.zip
            && d.batch.is_none()
            && d.archive_class.is_none()
            && !d.zero_payload
            && !d.has_managed_encryption()
            && d.checksum.is_none()
            && d.minimum_size() > 0,
        "atomic pool requires writable nonempty standard objects without encryption or checksum settings"
    );
    engine::validate_concurrency(args.concurrency)?;
    engine::validate_buffers(
        d.size
            .saturating_mul(usize::from(args.keys) + args.concurrency),
    )?;
    d.id = uuid::Uuid::new_v4().to_string();
    d.objects = args.keys.into();
    d.seed_objects = None;
    d.seed = args.seed.unwrap_or(d.seed);
    d.validate()?;
    let client = d.client().await?;
    let mut clients = vec![client.clone()];
    for url in &d.peer_endpoints {
        clients.push(Client::from_conf(
            client.config().to_builder().endpoint_url(url).build(),
        ));
    }
    let writers = clients.len();
    if let Some(observer) = &d.observe_endpoint
        && d.endpoint.as_ref() != Some(observer)
        && !d.peer_endpoints.contains(observer)
    {
        clients.push(d.observer(&client));
    }
    let (path, _lock) = init_run(
        args.template.parent().context("missing output directory")?,
        &d,
    )?;
    let dir = path.join("atomic-pool");
    std::fs::create_dir(&dir)?;
    let mut counts = BTreeMap::new();
    let pool = Pool {
        d: &d,
        clients,
        writers,
    };
    let result = pool.exercise(&args, &mut counts).await;
    let cleanup = engine::clean(&client, &d, false).await;
    let summary = serde_json::json!({"keys":args.keys,"rounds":args.rounds,"concurrency":args.concurrency,
        "endpoints":pool.clients.len(),"seed":d.seed,"list_weight":args.list_weight,"scheduled":counts,"verified":result.is_ok(),
        "failure":result.as_ref().err().map(|e|diagnostic::clean(format!("{e:#}"))),"cleaned":cleanup.is_ok()});
    save(&dir.join("summary.json"), &summary)?;
    println!("{summary}");
    cleanup.with_context(|| format!("recover with s3anvil clean {}", path.display()))?;
    result
}
