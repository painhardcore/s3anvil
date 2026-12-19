use crate::{open, wire::Conn};
use anyhow::{Context, Result, ensure};
use clap::{Args, ValueEnum};
use http_body_util::BodyExt;
use hyper::Method;
use std::{path::PathBuf, time::Duration};
use tokio::io::AsyncWriteExt;

#[derive(Clone, Copy, ValueEnum)]
enum Profiler {
    Cpu,
    Cpuio,
    Mem,
    Block,
    Mutex,
    Trace,
    Threads,
}

impl Profiler {
    fn name(self) -> &'static str {
        match self {
            Self::Cpu => "cpu",
            Self::Cpuio => "cpuio",
            Self::Mem => "mem",
            Self::Block => "block",
            Self::Mutex => "mutex",
            Self::Trace => "trace",
            Self::Threads => "threads",
        }
    }
}

#[derive(Args)]
pub struct ArgsProfile {
    run: PathBuf,
    #[arg(long = "type", value_enum, default_value = "cpu")]
    kind: Profiler,
    #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..=600))]
    duration: u64,
    #[arg(long)]
    output: PathBuf,
}

pub async fn run(args: ArgsProfile) -> Result<()> {
    let dataset = open(&args.run)?;
    ensure!(!dataset.iceberg, "profiling requires an S3 endpoint");
    ensure!(!args.output.try_exists()?, "profile output already exists");
    let parent = args
        .output
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."));
    let temporary = tempfile::NamedTempFile::new_in(parent)?;
    let mut profile = tokio::fs::File::from_std(temporary.reopen()?);
    let mut conn = Conn::admin(&dataset).await?;
    let query = format!(
        "duration={}s&profilerType={}",
        args.duration,
        args.kind.name()
    );
    tokio::time::timeout(Duration::from_secs(args.duration + 30), async {
        let response = conn
            .send_admin(Method::POST, "/minio/admin/v3/profile", &query)
            .await?;
        let mut body = response.into_body();
        while let Some(frame) = body.frame().await {
            if let Ok(bytes) = frame?.into_data() {
                profile.write_all(&bytes).await?;
            }
        }
        profile.sync_all().await?;
        Ok::<(), anyhow::Error>(())
    })
    .await
    .context("server profile timed out")??;
    let archive =
        zip::ZipArchive::new(temporary.reopen()?).context("invalid server profile archive")?;
    ensure!(
        !archive.is_empty(),
        "server returned an empty profile archive"
    );
    temporary
        .persist_noclobber(&args.output)
        .context("save server profile")?;
    println!("{}", args.output.display());
    Ok(())
}
