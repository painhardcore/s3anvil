use crate::{
    Dataset, Op, STOP, cluster, diagnostic,
    engine::{self, Upload},
    init_run,
    integrity::CustomerKey,
    open, save,
};
use anyhow::{Context, Result, ensure};
use aws_sdk_s3::types::CompletedPart;
use futures_util::stream::{FuturesUnordered, StreamExt};
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
};

#[derive(clap::Args)]
pub struct Args {
    #[arg(help = "Existing run providing the destination bucket and object settings")]
    template: PathBuf,
    #[arg(long = "agent", required = true)]
    agents: Vec<String>,
    #[arg(long)]
    size: usize,
    #[arg(long)]
    part_size: Option<usize>,
    #[arg(long, default_value_t = 1)]
    part_concurrency: usize,
    #[arg(long,default_value_t=300,value_parser=clap::value_parser!(u64).range(1..=86400))]
    timeout_s: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Job {
    dataset: Dataset,
    upload: String,
    shard: usize,
    agents: usize,
    concurrency: usize,
}

#[derive(Serialize, Deserialize)]
struct Receipt {
    number: i32,
    etag: String,
    crc32: Option<String>,
    crc32c: Option<String>,
    crc64: Option<String>,
    sha1: Option<String>,
    sha256: Option<String>,
    xxhash128: Option<String>,
    xxhash3: Option<String>,
    xxhash64: Option<String>,
    sha512: Option<String>,
    md5: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct Response {
    shard: usize,
    parts: Vec<Receipt>,
    elapsed_us: Vec<u64>,
}

fn prepare(d: &mut Dataset, agents: usize, concurrency: usize) -> Result<usize> {
    d.validate()?;
    ensure!(
        !d.read_only()
            && d.objects == 1
            && !d.managed_buckets
            && d.bucket_count() == 1
            && !d.write_only
            && !d.zip
            && !d.iceberg
            && d.batch.is_none()
            && d.archive_class.is_none()
            && d.worker_prefixes.is_none()
            && d.peer_endpoints.is_empty()
            && d.observe_endpoint.is_none()
            && !d.random_size
            && d.min_size.is_none()
            && d.size_weights.is_none()
            && d.min_part_size.is_none(),
        "shared upload requires one writable bucket, one endpoint and fixed sizes"
    );
    let count = d.size.div_ceil(d.maximum_part_size());
    ensure!(
        (2..=count).contains(&agents) && count <= crate::MAX_MULTIPART_PARTS,
        "shared upload requires at least two agents and one part per agent"
    );
    ensure!(
        (1..=8).contains(&concurrency),
        "part concurrency must be 1..8"
    );
    engine::validate_concurrency(agents * concurrency)?;
    engine::validate_buffers(d.maximum_part_size() * concurrency)?;
    if d.sse_c {
        d.customer_key = Some(CustomerKey::from_env()?.into());
    }
    Ok(count)
}

pub async fn agent() -> Result<()> {
    let Job {
        mut dataset,
        upload,
        shard,
        agents,
        concurrency,
    } = serde_json::from_reader(std::io::stdin().lock())?;
    prepare(&mut dataset, agents, concurrency)?;
    ensure!(
        shard < agents && !upload.is_empty(),
        "invalid upload assignment"
    );
    let client = dataset.client().await?;
    let key = dataset.key(0);
    let mut elapsed_us = Vec::new();
    let parts = Upload {
        client: &client,
        dataset: &dataset,
        n: 0,
        key: &key,
    }
    .parts(
        &upload,
        dataset.endpoint.as_deref().unwrap_or_default(),
        concurrency,
        (shard, agents),
        &mut elapsed_us,
    )
    .await?;
    let parts = parts
        .into_iter()
        .map(|p| {
            Ok(Receipt {
                number: p.part_number.context("missing part number")?,
                etag: p.e_tag.context("missing ETag")?,
                crc32: p.checksum_crc32,
                crc32c: p.checksum_crc32_c,
                crc64: p.checksum_crc64_nvme,
                sha1: p.checksum_sha1,
                sha256: p.checksum_sha256,
                xxhash128: p.checksum_xxhash128,
                xxhash3: p.checksum_xxhash3,
                xxhash64: p.checksum_xxhash64,
                sha512: p.checksum_sha512,
                md5: p.checksum_md5,
            })
        })
        .collect::<Result<_>>()?;
    serde_json::to_writer(
        std::io::stdout().lock(),
        &Response {
            shard,
            parts,
            elapsed_us,
        },
    )?;
    Ok(())
}

async fn remote(host: &str, job: Job) -> Result<Response> {
    let mut child = Command::from(cluster::agent_command(host)?)
        .arg("upload-agent")
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut stdin = child.stdin.take().context("agent stdin")?;
    stdin.write_all(&serde_json::to_vec(&job)?).await?;
    drop(stdin);
    let mut data = Vec::new();
    let limit = 16 << 20;
    child
        .stdout
        .take()
        .context("agent stdout")?
        .take(limit)
        .read_to_end(&mut data)
        .await?;
    ensure!(data.len() < limit as usize, "oversized agent response");
    ensure!(child.wait().await?.success(), "upload agent failed");
    let response: Response =
        serde_json::from_slice(&data).map_err(|_| anyhow::anyhow!("invalid upload response"))?;
    ensure!(response.shard == job.shard, "wrong upload shard");
    let numbers = (job.shard + 1..=job.dataset.size.div_ceil(job.dataset.maximum_part_size()))
        .step_by(job.agents);
    ensure!(
        response.parts.iter().map(|p| p.number as usize).eq(numbers)
            && response.parts.iter().all(|p| !p.etag.is_empty())
            && response.parts.len() == response.elapsed_us.len(),
        "invalid multipart receipts"
    );
    Ok(response)
}

async fn collect(
    args: &Args,
    upload: &Upload<'_>,
    id: &str,
    report: &mut serde_json::Value,
) -> Result<Vec<CompletedPart>> {
    let mut tasks = FuturesUnordered::new();
    for (shard, host) in args.agents.iter().enumerate() {
        let job = Job {
            dataset: upload.dataset.clone(),
            upload: id.into(),
            shard,
            agents: args.agents.len(),
            concurrency: args.part_concurrency,
        };
        tasks.push(async move {
            remote(host, job)
                .await
                .with_context(|| format!("upload agent {shard}"))
        });
    }
    let mut parts = Vec::new();
    let mut failure = None;
    while let Some(done) = tasks.next().await {
        match done {
            Ok(response) => {
                report["agents"][response.shard] = serde_json::json!({"shard":response.shard,
                    "part_numbers":response.parts.iter().map(|p|p.number).collect::<Vec<_>>(),
                    "part_latencies_us":response.elapsed_us});
                parts.extend(response.parts.into_iter().map(|p| {
                    CompletedPart::builder()
                        .part_number(p.number)
                        .e_tag(p.etag)
                        .set_checksum_crc32(p.crc32)
                        .set_checksum_crc32_c(p.crc32c)
                        .set_checksum_crc64_nvme(p.crc64)
                        .set_checksum_sha1(p.sha1)
                        .set_checksum_sha256(p.sha256)
                        .set_checksum_xxhash128(p.xxhash128)
                        .set_checksum_xxhash3(p.xxhash3)
                        .set_checksum_xxhash64(p.xxhash64)
                        .set_checksum_sha512(p.sha512)
                        .set_checksum_md5(p.md5)
                        .build()
                }));
            }
            Err(error) => {
                failure.get_or_insert(error);
            }
        }
    }
    if let Some(error) = failure {
        return Err(error);
    }
    parts.sort_unstable_by_key(|p| p.part_number());
    Ok(parts)
}

pub async fn run(args: Args) -> Result<()> {
    let mut stop = STOP.subscribe();
    cluster::validate_hosts(&args.agents)?;
    let mut dataset = open(&args.template)?;
    dataset.id = uuid::Uuid::new_v4().to_string();
    dataset.size = args.size;
    dataset.objects = 1;
    dataset.seed_objects = None;
    dataset.part_size = Some(
        args.part_size
            .unwrap_or_else(|| dataset.maximum_part_size()),
    );
    let count = prepare(&mut dataset, args.agents.len(), args.part_concurrency)?;
    let client = dataset.client().await?;
    let (path, _lock) = init_run(
        args.template.parent().context("missing output directory")?,
        &dataset,
    )?;
    let evidence = path.join("shared-upload");
    std::fs::create_dir(&evidence)?;
    let key = dataset.key(0);
    let upload = Upload {
        client: &client,
        dataset: &dataset,
        n: 0,
        key: &key,
    };
    let mut report = serde_json::json!({"parts":count,"agents":vec![None::<usize>;args.agents.len()],"verified_bytes":0});
    let result: Result<()> = async {
        ensure!(!*stop.borrow(), "shared upload cancelled");
        let id = upload.create().await.context("create shared upload")?;
        let limit = Duration::from_secs(args.timeout_s);
        let parts = tokio::select! {
            _ = stop.wait_for(|signal| *signal) => Err(anyhow::anyhow!("shared upload cancelled")),
            result = tokio::time::timeout(limit, collect(&args, &upload, &id, &mut report)) => {
                result.context("upload agents timed out").and_then(|parts| parts)
            }
        };
        let completed = match parts {
            Ok(parts) => upload
                .complete(&id, parts)
                .await
                .context("complete shared upload"),
            Err(error) => Err(error),
        };
        if let Err(error) = completed {
            let aborted = upload.abort(&id).await;
            report["aborted"] = aborted.is_ok().into();
            if let Err(abort_error) = aborted {
                report["abort_failure"] = diagnostic::clean(abort_error.to_string()).into();
            }
            return Err(error);
        }
        let bytes = engine::single_request(&client, &dataset, Op::Get, 0, None)
            .await
            .context("verify shared upload")?;
        ensure!(bytes == args.size as u64, "wrong shared object size");
        report["verified_bytes"] = bytes.into();
        Ok(())
    }
    .await;
    if let Err(error) = &result {
        report["failure"] = diagnostic::clean(format!("{error:#}")).into();
        let cleanup = engine::clean(&client, &dataset, false).await;
        report["cleaned"] = cleanup.is_ok().into();
        if let Err(error) = cleanup {
            report["cleanup_failure"] = diagnostic::clean(error.to_string()).into();
        }
    }
    save(&evidence.join("summary.json"), &report)?;
    println!("{report}");
    if report["cleaned"] == false {
        return result.with_context(|| format!("recover with s3anvil clean {}", path.display()));
    }
    result
}
