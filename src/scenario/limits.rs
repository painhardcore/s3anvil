use super::{Dataset, Load, Op, Phase};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::time::Duration;

#[derive(clap::Args, Default, PartialEq, Serialize)]
pub struct Limits {
    #[arg(
        long,
        help = "Print the validated workload without contacting S3 or starting agents"
    )]
    pub preview: bool,
    #[arg(
        long,
        requires = "preview",
        help = "Estimate request, transfer and retained storage charges from a JSON rate card"
    )]
    #[serde(skip)]
    prices: Option<std::path::PathBuf>,
    #[arg(
        long,
        help = "Limit logical object writes, including overwrites and seeding"
    )]
    max_objects: Option<u64>,
    #[arg(
        long,
        help = "Limit logical object payload bytes across reads and writes"
    )]
    max_bytes: Option<u64>,
    #[arg(
        long,
        help = "Limit scheduled logical operations, including preparation and warm-up"
    )]
    max_requests: Option<u64>,
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..=86400), help = "Stop workload after this many seconds, then drain and clean up")]
    max_duration: Option<u64>,
}

#[derive(Serialize)]
struct Bounds {
    requests: Option<u64>,
    object_writes: Option<u64>,
    payload_bytes: Option<u64>,
}

fn add(total: Option<u64>, next: Option<u64>) -> Option<u64> {
    total?.checked_add(next?)
}

impl Bounds {
    fn include(&mut self, phase: &Phase, count: Option<u64>, size: u64) {
        let (writes, payloads) = match phase.op {
            Op::Put | Op::MultipartPut | Op::Copy => (count, count),
            Op::Get | Op::ZipGet | Op::Range => (Some(0), count),
            Op::Stat | Op::Delete | Op::List | Op::ListScan => (Some(0), Some(0)),
            Op::Mixed => {
                let mix = phase.load.mixed_weights();
                let writes = if mix.put == 0 { Some(0) } else { count };
                let multiplier = phase
                    .load
                    .ycsb
                    .map_or(1, crate::ycsb::Profile::max_payloads);
                let payloads = if mix.get == 0 && mix.put == 0 && mix.range == 0 {
                    Some(0)
                } else {
                    count.and_then(|n| n.checked_mul(multiplier))
                };
                (writes, payloads)
            }
            _ => (None, None),
        };
        self.requests = add(self.requests, count);
        self.object_writes = add(self.object_writes, writes);
        self.payload_bytes = add(
            self.payload_bytes,
            payloads.and_then(|n| n.checked_mul(size)),
        );
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Prices {
    per_1000_requests: f64,
    per_gib_transferred: f64,
    per_gib_month: f64,
    retention_hours: f64,
}

impl Prices {
    fn estimate(&self, bounds: &Bounds, size: u64) -> Result<serde_json::Value> {
        ensure!(
            [
                self.per_1000_requests,
                self.per_gib_transferred,
                self.per_gib_month,
                self.retention_hours
            ]
            .iter()
            .all(|n| n.is_finite() && *n >= 0.0),
            "price inputs must be finite and nonnegative"
        );
        let gib = 1073741824.0;
        let requests = bounds
            .requests
            .map(|n| n as f64 / 1000.0 * self.per_1000_requests);
        let transfer = bounds
            .payload_bytes
            .map(|n| n as f64 / gib * self.per_gib_transferred);
        let storage = bounds.object_writes.map(|n| {
            n as f64 * size as f64 / gib * self.per_gib_month * (self.retention_hours / 730.0)
        });
        let total = requests
            .zip(transfer)
            .zip(storage)
            .map(|((r, t), s)| r + t + s);
        ensure!(
            [requests, transfer, storage, total]
                .into_iter()
                .flatten()
                .all(f64::is_finite),
            "estimated cost overflow"
        );
        Ok(
            json!({"requests":requests,"transfer":transfer,"storage":storage,"retention_hours":self.retention_hours,"total":total,"unit":"logical operations"}),
        )
    }
}

impl Limits {
    pub fn check(
        &self,
        d: &Dataset,
        phases: &[Vec<Phase>],
        warmup: &[Vec<Phase>],
        prepare: bool,
        cleanup: bool,
        listing: Option<&crate::discover::Listing<'_>>,
    ) -> Result<()> {
        let first = &phases[0][0];
        let seed = Phase {
            op: first.op,
            concurrency: first.concurrency,
            load: Load::default(),
            agents: Vec::new(),
        };
        let mut totals = Bounds {
            requests: Some(0),
            object_writes: Some(0),
            payload_bytes: Some(0),
        };
        let mut stages = Vec::new();
        let write_size = if d.zip {
            let count = d.bucket_count() as u64;
            let size = crate::zip_workload::max_archive_bytes(d);
            totals.requests = Some(count);
            totals.object_writes = Some(count);
            totals.payload_bytes = count.checked_mul(size);
            stages.push(json!({"stage":"zip-prepare", "archives":count, "max_archive_bytes":size}));
            size
        } else {
            d.size as u64
        };
        let mut retention = false;
        let mut stage = |kind: &str, groups: &[Phase], objects: u64| -> Result<()> {
            let mut work = Vec::new();
            for phase in groups {
                let load = phase.load;
                let shards = phase.agents.len().max(1) as u64;
                let count =
                    load.scheduled(load.default_requests(phase.op, objects, d.bucket_count()))?;
                let live_seed = if load.live_keys.is_some() { objects } else { 0 };
                if live_seed > 0 {
                    totals.include(&seed, Some(live_seed), d.size as u64);
                }
                totals.include(phase, count, d.size as u64);
                retention |= phase.op == Op::Retention;
                if self.preview {
                    work.push(json!({
                        "op": phase.op, "concurrency": phase.concurrency, "scheduled": count,
                        "start_at": load.start_at, "pause_s": load.pause_s, "duration_s": load.duration(), "rate": load.rate, "end_rate": load.end_rate, "burst_size": load.burst_size, "poisson": load.poisson, "shards": shards,
                        "bandwidth":load.bandwidth,"agent_bandwidth":load.agent_bandwidth,"worker_bandwidth":load.worker_bandwidth,
                        "range_concurrency": load.range_concurrency,"sdk":load.sdk, "signature_v2":load.signature_v2,"signed_options":load.signed_options,"fault":load.fault,"fault_every":load.fault_every,"fault_attempts":load.fault_attempts,
                        "key_order": load.selection(), "byte_range": load.byte_range, "random_range": load.random_range,
                        "autoterm":load.autoterm, "autoterm_window_s":load.autoterm_window_s, "autoterm_tolerance":load.autoterm_tolerance,
                        "cosbench": load.cosbench_group.map(|i| &d.cosbench_groups[i]),
                        "read_scope": load.read_scope, "write_scope": load.write_scope,
                        "delete_batch_size": load.delete_batch_size, "fresh_keys": load.fresh_keys, "live_keys": load.live_keys, "live_seed": live_seed,
                        "repeat": load.repeat, "dynamic": load.dynamic, "random_parts": load.random_parts, "endpoint_select": load.endpoint_select,
                        "ycsb": load.ycsb, "sequence": load.sequence, "mix": if phase.op == Op::Mixed {Some(load.mixed_weights())} else {load.mix},
                    }));
                }
            }
            if self.preview {
                stages.push(json!({"stage": kind, "dataset_objects": listing.is_none().then_some(objects), "groups": work,
                                  "concurrency": groups.iter().map(|g| g.concurrency).sum::<usize>()}));
            }
            Ok(())
        };
        if prepare {
            stage("prepare", std::slice::from_ref(&seed), d.objects)?;
        }
        stage("measure", &phases[0], d.seed_objects.unwrap_or(d.objects))?;
        for groups in warmup {
            stage("warmup", groups, d.objects)?;
        }
        for groups in &phases[1..] {
            stage("measure", groups, d.objects)?;
        }
        if listing.is_some() && first.op != Op::Stat {
            totals.payload_bytes = None;
        }
        for (flag, limit, bound) in [
            ("max-objects", self.max_objects, totals.object_writes),
            ("max-bytes", self.max_bytes, totals.payload_bytes),
            ("max-requests", self.max_requests, totals.requests),
        ] {
            if let Some(limit) = limit {
                let bound =
                    bound.with_context(|| format!("cannot prove --{flag} for this workload"))?;
                ensure!(
                    bound <= limit,
                    "workload bound {bound} exceeds --{flag} {limit}"
                );
            }
        }
        if self.preview {
            let buckets: Vec<_> = d
                .buckets()
                .map(|b| {
                    if d.managed_buckets {
                        b.replace(&d.id, "{run}")
                    } else {
                        b.to_owned()
                    }
                })
                .collect();
            let estimate = self
                .prices
                .as_ref()
                .map(|file| crate::read::<Prices>(file)?.estimate(&totals, write_size))
                .transpose()?;
            let prefix = listing.map_or_else(
                || d.prefix().replace(&d.id, "{run}"),
                |l| l.prefix.to_owned(),
            );
            let discovery = listing.map(|l| json!({"flat":l.flat, "limit":l.limit, "versions_per_key":l.versions_per_key, "skip_empty":l.skip_empty}));
            println!(
                "{}",
                json!({
                    "endpoints": d.endpoint.iter().chain(&d.peer_endpoints).collect::<Vec<_>>(),
                    "interface": d.interface, "observe_endpoint": d.observe_endpoint, "buckets": buckets, "managed_buckets": d.managed_buckets,
                    "prefix": prefix, "discovery":discovery, "worker_prefixes": d.worker_prefixes, "key_pattern": d.key_pattern, "key_owner": if d.cosbench_groups.is_empty() { "key index modulo shard count within each group" } else { "COSBench selector groups share their keys across agents. Other groups partition by key index." },
                    "estimated_cost":estimate, "min_object_bytes":listing.is_none().then(|| d.minimum_size()), "max_object_bytes":listing.is_none().then_some(d.size), "size_weights":d.size_weights, "stages": stages, "bounds": totals, "limits": self,
                    "random_size": d.random_size, "checksum":d.checksum,"retention_requested": retention, "archive_class": d.archive_class,
                    "cleanup": cleanup, "delete_managed_buckets": cleanup && d.managed_buckets,
                })
            );
        }
        Ok(())
    }

    pub async fn execute(&self, work: impl Future<Output = Result<()>>) -> Result<()> {
        let Some(seconds) = self.max_duration else {
            return work.await;
        };
        tokio::pin!(work);
        tokio::select! {
            result = &mut work => result,
            _ = tokio::time::sleep(Duration::from_secs(seconds)) => {
                crate::STOP.send_replace(true);
                let message = format!("workload reached --max-duration {seconds}");
                work.await.context(message.clone())?;
                anyhow::bail!(message)
            }
        }
    }
}
