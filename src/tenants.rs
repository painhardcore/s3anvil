use crate::{Dataset, Load, Op, STOP, diagnostic, engine, init_run, lock, open, read};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};
use tokio::sync::OnceCell;

#[derive(clap::Args)]
pub struct Args {
    file: PathBuf,
    #[arg(long)]
    preview: bool,
    #[arg(long)]
    max_requests: Option<u64>,
    #[arg(long)]
    max_bytes: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Tenant {
    name: String,
    profile: String,
    run: PathBuf,
    op: Op,
    concurrency: usize,
    requests: u64,
    rate: Option<u64>,
    max_bytes: Option<u64>,
}

struct Job {
    spec: Tenant,
    d: Dataset,
    load: Load,
    bytes: u64,
}

impl Job {
    async fn execute(&self, client: aws_sdk_s3::Client) -> Result<serde_json::Value> {
        let target = if self.spec.op == Op::Put {
            Some(init_run(
                self.spec.run.parent().context("missing output directory")?,
                &self.d,
            )?)
        } else {
            None
        };
        let path = target.as_ref().map_or(&self.spec.run, |(dir, _)| dir);
        let sdk = OnceCell::new_with(Some(client.clone()));
        let result = engine::run_local(
            &sdk,
            path,
            &self.d,
            self.spec.op,
            self.spec.concurrency,
            self.load,
        )
        .await;
        if target.is_some() {
            engine::clean(&client, &self.d, false)
                .await
                .with_context(|| format!("recover with s3anvil clean {}", path.display()))?;
        }
        let (file, report) = result?;
        let mut row = report.summary()?;
        row["result"] = json!(file);
        row["passed"] = json!(
            report.failed == 0
                && report.first_error.is_none()
                && report.cancelled == 0
                && !report.interrupted
                && report.unaccounted()? == 0
        );
        Ok(row)
    }
}

pub async fn run(args: Args) -> Result<()> {
    let _stop = STOP.subscribe();
    let tenants: Vec<Tenant> = read(&args.file)?;
    ensure!(!tenants.is_empty(), "expected at least one tenant");
    let mut names = BTreeSet::new();
    let mut jobs = Vec::new();
    let mut locks = BTreeMap::new();
    let mut requests = 0u64;
    let mut bytes = 0u64;
    let mut buffers = 0usize;
    let mut workers = 0usize;
    for mut spec in tenants {
        ensure!(
            !spec.name.is_empty()
                && !crate::diagnostic::sensitive(&spec.name)
                && spec
                    .name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
                && names.insert(spec.name.clone()),
            "invalid or duplicate tenant name"
        );
        ensure!(
            !spec.profile.trim().is_empty(),
            "tenant needs an AWS profile"
        );
        ensure!(
            matches!(spec.op, Op::Get | Op::Range | Op::Stat | Op::Put),
            "tenants support get, range, stat and put"
        );
        ensure!(spec.requests > 0, "tenant request quota must be positive");
        spec.run = args
            .file
            .parent()
            .context("missing scenario directory")?
            .join(&spec.run)
            .canonicalize()?;
        if !args.preview && !locks.contains_key(&spec.run) {
            locks.insert(spec.run.clone(), lock(&spec.run)?);
        }
        let mut d = open(&spec.run)?;
        ensure!(
            !d.anonymous && !d.sse_c && !d.iceberg && !d.zip && d.batch.is_none() && !d.write_only,
            "tenant requires a standard authenticated S3 dataset"
        );
        let load = Load {
            requests: Some(spec.requests),
            rate: spec.rate,
            sdk: true,
            size_only: d.read_only() && spec.op != Op::Stat,
            ..Default::default()
        };
        if spec.op == Op::Put {
            ensure!(
                !d.read_only() && !d.managed_buckets && d.archive_class.is_none(),
                "tenant writes require a writable template in an existing bucket"
            );
            d.id = uuid::Uuid::new_v4().to_string();
            d.objects = spec.requests;
            d.seed_objects = None;
            d.validate()?;
        }
        engine::validate_phase(&d, spec.op, load, spec.concurrency, 1)?;
        workers = workers.saturating_add(spec.concurrency);
        buffers =
            buffers.saturating_add(engine::phase_buffers(&d, spec.op, &load, spec.concurrency));
        let maximum = if spec.op == Op::Stat {
            0
        } else {
            d.size as u64
        };
        let volume = maximum
            .checked_mul(spec.requests)
            .context("tenant byte bound overflow")?;
        ensure!(
            spec.max_bytes.is_none_or(|cap| volume <= cap),
            "tenant {} exceeds its byte quota",
            spec.name
        );
        requests = requests
            .checked_add(spec.requests)
            .context("request bound overflow")?;
        bytes = bytes.checked_add(volume).context("byte bound overflow")?;
        jobs.push(Job {
            spec,
            d,
            load,
            bytes: volume,
        });
    }
    engine::validate_concurrency(workers)?;
    engine::validate_buffers(buffers)?;
    ensure!(
        args.max_requests.is_none_or(|cap| requests <= cap),
        "tenants exceed --max-requests"
    );
    ensure!(
        args.max_bytes.is_none_or(|cap| bytes <= cap),
        "tenants exceed --max-bytes"
    );
    if args.preview {
        let rows=jobs.iter().map(|j|json!({"name":j.spec.name,"requests":j.spec.requests,"op":j.spec.op,"rate":j.spec.rate,"max_bytes":j.bytes,"concurrency":j.spec.concurrency,"cleanup":j.spec.op==Op::Put})).collect::<Vec<_>>();
        println!(
            "{}",
            json!({"max_bytes":bytes,"requests":requests,"tenants":rows})
        );
        return Ok(());
    }
    let mut clients = Vec::new();
    for job in &jobs {
        clients.push(job.d.client_for(Some(&job.spec.profile)).await?);
    }
    let rows =
        futures_util::future::join_all(jobs.iter().zip(clients).map(|(job, client)| async move {
            let mut row = match job.execute(client).await {
                Ok(row) => row,
                Err(error) => {
                    json!({"passed":false,"error":diagnostic::clean(format!("{error:#}"))})
                }
            };
            row["name"] = json!(job.spec.name);
            row
        }))
        .await;
    println!("{}", json!({"tenants":rows}));
    ensure!(
        rows.iter().all(|r| r["passed"] == true),
        "tenant workload failed"
    );
    Ok(())
}
