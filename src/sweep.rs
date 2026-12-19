use crate::{Dataset, Existing, Load, Op, cluster, engine, lock, open, save};
use anyhow::{Context, Result, ensure};
use serde::Serialize;
use std::{fs, path::PathBuf};
use tokio::sync::OnceCell;

#[derive(clap::Args)]
pub struct Args {
    run: PathBuf,
    #[arg(
        long = "agent",
        help = "Run each trial on these SSH hosts or local agents"
    )]
    agents: Vec<String>,
    #[arg(long, value_enum, default_value = "get")]
    op: Op,
    #[arg(long, value_delimiter = ',', default_value = "1")]
    concurrency: Vec<usize>,
    #[arg(
        long,
        value_delimiter = ',',
        help = "Increasing rates in operations per second. Omit for a closed-loop concurrency sweep"
    )]
    rates: Vec<u64>,
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    max_p99_us: u64,
    #[arg(long, default_value_t = 0.0)]
    max_error_pct: f64,
    #[arg(long, default_value_t = 0.0)]
    max_miss_pct: f64,
    #[command(flatten)]
    load: Load,
}

#[derive(Clone, Copy, Serialize)]
struct Setting {
    concurrency: usize,
    rate: Option<u64>,
}

#[derive(Serialize)]
struct Trial {
    #[serde(flatten)]
    setting: Setting,
    result: String,
    ops_s: f64,
    p99_us: Option<u64>,
    error_pct: f64,
    miss_pct: f64,
    passed: bool,
    complete: bool,
    retest: bool,
}

impl Args {
    async fn trial(
        &self,
        client: &OnceCell<aws_sdk_s3::Client>,
        dataset: &Dataset,
        setting: Setting,
        retest: bool,
    ) -> Result<Trial> {
        let load = Load {
            rate: setting.rate,
            ..self.load
        };
        let (file, result, complete) = if self.agents.is_empty() {
            let (file, report) = engine::run_local(
                client,
                &self.run,
                dataset,
                self.op,
                setting.concurrency,
                load,
            )
            .await?;
            (file, report, true)
        } else {
            let dataset = dataset.clone();
            let op = self.op;
            let agents = self.agents.clone();
            let args = Existing {
                run: self.run.clone(),
                concurrency: setting.concurrency,
                load,
            };
            let outcome =
                tokio::task::spawn_blocking(move || cluster::collect(&dataset, op, args, agents))
                    .await??;
            (outcome.file, outcome.report, outcome.complete)
        };
        ensure!(!result.interrupted, crate::scenario::Interrupted);
        let histogram = result.histograms()?.0;
        let p99_us = (!histogram.is_empty()).then(|| histogram.value_at_quantile(0.99));
        let error_pct = result.failed as f64 * 100.0 / result.started.max(1) as f64;
        let miss_pct = result.missed as f64 * 100.0 / result.scheduled.max(1) as f64;
        let complete = complete
            && result.unaccounted()? == 0
            && result.cancelled == 0
            && (result.first_error.is_none() || result.failed > 0);
        let passed = complete
            && p99_us.is_some_and(|p99| p99 <= self.max_p99_us)
            && error_pct <= self.max_error_pct
            && miss_pct <= self.max_miss_pct;
        let trial = Trial {
            setting,
            result: file
                .file_name()
                .context("missing result filename")?
                .to_string_lossy()
                .into_owned(),
            ops_s: result.successful as f64 / result.elapsed_s,
            p99_us,
            error_pct,
            miss_pct,
            passed,
            complete,
            retest,
        };
        eprintln!("{}", serde_json::to_string(&trial)?);
        Ok(trial)
    }
}

pub async fn run(args: Args) -> Result<()> {
    ensure!(
        args.load.start_at.is_none() && args.load.end_rate.is_none(),
        "steady sweep trials cannot use --start-at or --end-rate"
    );
    ensure!(
        matches!(
            args.op,
            Op::Get | Op::Stat | Op::Range | Op::List | Op::ListScan | Op::ZipGet | Op::Multipart
        ),
        "sweeps require get, stat, range, list, list-scan, multipart or zip-get"
    );
    ensure!(
        args.load.duration_s.is_some()
            && args.load.requests.is_none()
            && args.load.rate.is_none()
            && !args.load.autoterm,
        "supply --duration and optional --rates without --rate, --requests or --autoterm"
    );
    ensure!(
        (0.0..=100.0).contains(&args.max_error_pct) && (0.0..=100.0).contains(&args.max_miss_pct),
        "percentages must be between 0 and 100"
    );
    ensure!(
        args.concurrency.windows(2).all(|p| p[0] < p[1])
            && args.rates.windows(2).all(|p| p[0] < p[1]),
        "rates and concurrency must be strictly increasing"
    );
    let _lock = lock(&args.run)?;
    let dataset = open(&args.run)?;
    let closed = args.rates.is_empty();
    let series_count = if closed { 1 } else { args.concurrency.len() };
    let point_count = if closed {
        args.concurrency.len()
    } else {
        args.rates.len()
    };
    let args = &args;
    let series = |row: usize| {
        (0..point_count).map(move |col| Setting {
            concurrency: args.concurrency[if closed { col } else { row }],
            rate: args.rates.get(col).copied(),
        })
    };
    for setting in (0..series_count).flat_map(series) {
        let load = Load {
            rate: setting.rate,
            ..args.load
        };
        let count = if args.agents.is_empty() {
            engine::validate_phase(&dataset, args.op, load, setting.concurrency, 1)?
        } else {
            cluster::validate_phase(&dataset, args.op, load, setting.concurrency, &args.agents)?
        };
        let workers = count.unwrap_or(u64::MAX).min(setting.concurrency as u64);
        engine::validate_buffers(engine::phase_buffers(
            &dataset,
            args.op,
            &load,
            workers as usize,
        ))?;
    }
    let dir = args.run.join("sweeps");
    fs::create_dir_all(&dir)?;
    let client = OnceCell::new();
    let mut results = Vec::new();
    let mut passed = true;
    for row in 0..series_count {
        let mut trials = Vec::new();
        let mut last_pass = None;
        let mut first_fail = None;
        for setting in series(row) {
            let trial = args.trial(&client, &dataset, setting, false).await?;
            if !trial.complete {
                trials.push(trial);
                break;
            }
            let pass = trial.passed;
            trials.push(trial);
            if !pass {
                first_fail = Some(setting);
                break;
            }
            last_pass = Some(setting);
        }
        let mut consistent = trials.iter().all(|trial| trial.complete);
        for (setting, expected) in [(last_pass, true), (first_fail, false)] {
            if let Some(setting) = setting {
                let trial = args.trial(&client, &dataset, setting, true).await?;
                consistent &= trial.complete && trial.passed == expected;
                trials.push(trial);
            }
        }
        passed &= consistent && last_pass.is_some();
        results.push(serde_json::json!({"trials":trials, "last_pass":last_pass, "first_fail":first_fail, "consistent":consistent}));
    }
    let summary = serde_json::json!({"op":args.op,"agents":args.agents.len().max(1),"duration_s":args.load.duration_s,"max_p99_us":args.max_p99_us,
        "max_error_pct":args.max_error_pct,"max_miss_pct":args.max_miss_pct,"series":results,"passed":passed});
    let file = dir.join(format!("{}.json", uuid::Uuid::new_v4()));
    save(&file, &summary)?;
    println!("{summary}");
    ensure!(
        passed,
        "sweep found no reproducible passing boundary in one or more series"
    );
    Ok(())
}
