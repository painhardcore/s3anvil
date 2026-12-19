use crate::response::{self, Response};
use crate::{Dataset, Op, STOP, engine, init_run, open, range::ReadRange, report::trace, save};
use anyhow::{Context, Result, ensure};
use aws_sdk_s3::Client;
use serde::Serialize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};
use tokio::{task::JoinSet, time::Instant};

#[derive(clap::Args)]
pub struct Args {
    #[arg(required = true)]
    traces: Vec<PathBuf>,
    #[arg(
        long,
        help = "Borrow bucket, object size and connection settings from an existing run"
    )]
    target: PathBuf,
    #[arg(long, default_value_t = 1.0)]
    speed: f64,
    #[arg(long, default_value_t = 4)]
    concurrency: usize,
    #[arg(long, default_value_t = 1_000_000)]
    max_requests: usize,
    #[arg(long, default_value_t = 1_000_000)]
    max_objects: usize,
    #[arg(long)]
    max_bytes: Option<u64>,
    #[arg(long)]
    preview: bool,
    #[arg(long, value_parser=clap::value_parser!(u16).range(400..600), help="Require this HTTP status for each recorded failed GET, range or stat")]
    failure_status: Option<u16>,
    #[arg(
        long,
        help = "After cleanup, retry and reduce trace windows around the failure"
    )]
    minimize: bool,
    #[arg(long, requires="minimize",value_parser=clap::value_parser!(u16).range(1..=256),help="Maximum events per retry window, default 8")]
    minimize_window: Option<u16>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Event {
    ordinal: Option<usize>,
    key: u64,
    pub start: i128,
    op: Op,
    bytes: u64,
    offset: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delete_count: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    failure_status: Option<u16>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    absent: bool,
}

#[derive(Debug, Serialize)]
struct Failure {
    #[serde(skip_serializing_if = "Option::is_none")]
    last_started: Option<usize>,
    worker: Option<usize>,
    event: Event,
    #[serde(flatten)]
    response: Response,
    actual: String,
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{:?} mapped key {} at {} ns: {}",
            self.event.op, self.event.key, self.event.start, self.actual
        )
    }
}
impl std::error::Error for Failure {}

impl Event {
    pub fn new(
        key: u64,
        start: i128,
        op: &str,
        bytes: u64,
        offset: Option<u64>,
        failure_status: Option<u16>,
    ) -> Result<Self> {
        let op = match op.to_ascii_uppercase().as_str() {
            "GET" => Op::Get,
            "PUT" => Op::Put,
            "STAT" | "HEAD" => Op::Stat,
            "DELETE" => Op::Delete,
            "RANGE" => Op::Range,
            _ => anyhow::bail!("unsupported replay operation"),
        };
        ensure!(
            (op == Op::Range) == offset.is_some(),
            "replaying a range requires its original offset"
        );
        ensure!(
            failure_status.is_none() || matches!(op, Op::Get | Op::Range | Op::Stat),
            "failed mutations cannot be replayed safely"
        );
        Ok(Self {
            failure_status,
            absent: false,
            key,
            start,
            op,
            bytes,
            offset,
            ordinal: None,
            delete_count: None,
        })
    }

    fn keys(&self) -> std::ops::Range<u64> {
        self.key..self.key + u64::from(self.delete_count.unwrap_or(1))
    }

    fn seed(key: u64, dataset: &Dataset) -> Self {
        Self {
            key,
            failure_status: None,
            absent: false,
            op: Op::Put,
            bytes: dataset.size as u64,
            start: 0,
            offset: None,
            ordinal: None,
            delete_count: None,
        }
    }

    async fn checked(
        &self,
        client: &Client,
        dataset: &Dataset,
        worker: Option<usize>,
    ) -> Result<()> {
        let (result, response) = response::capture(self.execute(client, dataset)).await;
        if let Some(expected) = self.failure_status {
            if result.is_err() && response.http_status == Some(expected) {
                return Ok(());
            }
            let actual = format!(
                "expected HTTP {expected}, observed {:?}",
                response.http_status
            );
            return Err(Failure {
                last_started: None,
                worker,
                event: self.clone(),
                response,
                actual,
            }
            .into());
        }
        let actual = match result {
            Ok(n) if n == self.bytes => return Ok(()),
            Ok(n) => format!("received {n} bytes"),
            Err(error) => crate::diagnostic::clean(format!("{error:#}")),
        };
        Err(Failure {
            last_started: None,
            worker,
            event: self.clone(),
            response,
            actual,
        }
        .into())
    }

    async fn execute(&self, client: &Client, dataset: &Dataset) -> Result<u64> {
        if self.delete_count.is_some() {
            let keys = self.keys().map(|n| dataset.key(n)).collect::<Vec<_>>();
            crate::checks::delete_batch(client, dataset.bucket_for(self.key), &keys).await?;
            Ok(0)
        } else {
            engine::single_request(client, dataset, self.op, self.key, self.range()?).await
        }
    }

    fn range(&self) -> Result<Option<ReadRange>> {
        self.offset
            .map(|first| {
                let last = first
                    .checked_add(self.bytes)
                    .and_then(|end| end.checked_sub(1))
                    .context("invalid range")?;
                format!("{first}-{last}").parse()
            })
            .transpose()
    }
}

struct Plan {
    workers: Vec<Vec<Event>>,
    seed: Vec<u64>,
    operations: BTreeMap<Op, u64>,
    bytes: u64,
    duration: Duration,
}

impl Plan {
    fn build(args: &Args, dataset: &mut Dataset) -> Result<Self> {
        engine::validate_concurrency(args.concurrency)?;
        ensure!(
            args.speed.is_finite() && args.speed > 0.0,
            "speed must be positive"
        );
        ensure!(
            !dataset.read_only()
                && !dataset.managed_buckets
                && !dataset.write_only
                && !dataset.zip
                && !dataset.iceberg
                && dataset.batch.is_none()
                && dataset.archive_class.is_none()
                && dataset.minimum_size() == dataset.size,
            "replay needs a writable fixed-size run in an existing bucket"
        );
        let events = trace::replay_events(
            &args.traces,
            args.max_requests,
            args.max_objects,
            args.failure_status,
        )?;
        let batched = events[0].delete_count.is_some();
        ensure!(
            !batched || dataset.bucket_count() == 1,
            "batch replay requires a single target bucket"
        );
        let mut live = vec![
            None;
            events
                .iter()
                .map(|event| event.keys().end as usize)
                .max()
                .context("empty trace")?
        ];
        dataset.id = uuid::Uuid::new_v4().to_string();
        dataset.objects = live.len() as u64;
        dataset.seed_objects = None;
        dataset.validate()?;
        let mut plan = Plan {
            workers: (0..args.concurrency.min(live.len()).min(events.len()))
                .map(|_| Vec::new())
                .collect(),
            seed: Vec::new(),
            operations: BTreeMap::new(),
            bytes: 0,
            duration: Duration::ZERO,
        };
        let mut buffer = 0;
        for (request, mut event) in events.into_iter().enumerate() {
            event.ordinal = Some(request);
            event.op.validate_dataset(dataset)?;
            buffer = buffer.max(engine::phase_buffers(
                dataset,
                event.op,
                &crate::Load {
                    delete_batch_size: event.delete_count,
                    ..Default::default()
                },
                plan.workers.len(),
            ));
            for n in event.keys() {
                let key = n as usize;
                if event.failure_status.is_some()
                    && (live[key] == Some(false)
                        || live[key].is_none() && event.failure_status == Some(404))
                {
                    event.absent = true;
                    live[key] = Some(false);
                    continue;
                }
                if event.op != Op::Put {
                    ensure!(
                        live[key] != Some(false),
                        "read or delete after removal of mapped key {key}"
                    );
                    if live[key].is_none() {
                        plan.seed.push(n);
                        plan.bytes = plan
                            .bytes
                            .checked_add(dataset.size as u64)
                            .context("seed byte overflow")?;
                    }
                }
                live[key] = Some(event.op != Op::Delete);
            }
            if event.failure_status.is_some() && event.op == Op::Get {
                event.bytes = dataset.size as u64;
            }
            match event.op {
                Op::Put | Op::Get => ensure!(
                    event.bytes == dataset.size as u64,
                    "payload length differs from target size"
                ),
                Op::Range => event
                    .range()?
                    .context("missing range")?
                    .validate(dataset.size)?,
                _ => ensure!(event.bytes == 0, "unexpected metadata payload"),
            }
            plan.bytes = plan
                .bytes
                .checked_add(event.bytes)
                .context("replay byte overflow")?;
            *plan.operations.entry(event.op).or_default() += 1;
            let ns = u64::try_from(event.start)?;
            plan.duration =
                Duration::try_from_secs_f64(Duration::from_nanos(ns).as_secs_f64() / args.speed)?;
            Instant::now()
                .checked_add(plan.duration)
                .context("replay clock overflow")?;
            event.start = i128::from(
                u64::try_from(plan.duration.as_nanos())
                    .context("scaled replay duration too long")?,
            );
            let worker = if batched { request } else { event.key as usize } % plan.workers.len();
            plan.workers[worker].push(event);
        }
        if !plan.seed.is_empty() {
            Op::Put.validate_dataset(dataset)?;
            buffer = buffer.max(engine::phase_buffers(
                dataset,
                Op::Put,
                &Default::default(),
                1,
            ));
        }
        engine::validate_buffers(buffer)?;
        ensure!(
            args.max_bytes.is_none_or(|limit| plan.bytes <= limit),
            "replay exceeds --max-bytes including seeds"
        );
        Ok(plan)
    }

    async fn execute(
        self: &Arc<Self>,
        client: &Client,
        dataset: &Arc<Dataset>,
    ) -> Result<serde_json::Value> {
        let mut stop = STOP.subscribe();
        for &key in &self.seed {
            ensure!(!*stop.borrow(), crate::scenario::Interrupted);
            Event::seed(key, dataset)
                .checked(client, dataset, None)
                .await
                .context("seed replay")?;
        }
        let start = Instant::now();
        let last_started = Arc::new(AtomicUsize::new(0));
        let mut tasks = JoinSet::new();
        let (cancel, _) = tokio::sync::watch::channel(false);
        for worker in 0..self.workers.len() {
            if self.workers[worker].is_empty() {
                continue;
            }
            let plan = self.clone();
            let client = client.clone();
            let dataset = dataset.clone();
            let last_started = last_started.clone();
            let mut cancelled = cancel.subscribe();
            tasks.spawn(async move {
                let mut max_delay = 0;
                for event in &plan.workers[worker] {
                    let due = start + Duration::from_nanos(u64::try_from(event.start)?);
                    if *cancelled.borrow() {
                        break;
                    }
                    if due > Instant::now() {
                        tokio::select! {
                            _ = cancelled.changed() => break,
                            _ = tokio::time::sleep_until(due) => {}
                        }
                    }
                    max_delay = max_delay.max(due.elapsed().as_micros());
                    if let Some(i) = event.ordinal {
                        last_started.fetch_max(i, Ordering::Relaxed);
                    }
                    if let Err(mut error) = event.checked(&client, &dataset, Some(worker)).await {
                        if let Some(failure) = error.downcast_mut::<Failure>() {
                            failure.last_started = Some(last_started.load(Ordering::Relaxed));
                        }
                        return Err(error);
                    }
                }
                Ok::<_, anyhow::Error>(max_delay)
            });
        }
        let mut max_delay = 0;
        let mut failure = None;
        while !tasks.is_empty() {
            tokio::select! {
                _ = stop.wait_for(|signal| *signal) => {failure = Some(crate::scenario::Interrupted.into()); break;}
                item = tasks.join_next() => {
                    match item.unwrap().map_err(anyhow::Error::from).and_then(|result| result) {
                        Ok(delay) => max_delay = max_delay.max(delay),
                        Err(error) => {failure = Some(error); break;}
                    }
                }
            }
        }
        cancel.send_replace(true);
        while tasks.join_next().await.is_some() {}
        if let Some(error) = failure {
            return Err(error);
        }
        Ok(
            serde_json::json!({"successful":self.operations.values().sum::<u64>(), "max_start_delay_us":max_delay,
                             "elapsed_s":start.elapsed().as_secs_f64()}),
        )
    }
    fn subset(&self, failure: &Failure, selected: &[usize], size: usize) -> Self {
        let mut candidate = Self {
            workers: vec![Vec::new(); self.workers.len()],
            operations: BTreeMap::new(),
            seed: Vec::new(),
            duration: Duration::ZERO,
            bytes: 0,
        };
        if failure.event.ordinal.is_some() {
            for (events, out) in self.workers.iter().zip(&mut candidate.workers) {
                let start =
                    events.partition_point(|event| event.ordinal < selected.first().copied());
                let end = events.partition_point(|event| event.ordinal <= selected.last().copied());
                out.extend(
                    events[start..end]
                        .iter()
                        .filter(|e| {
                            e.ordinal
                                .is_some_and(|i| selected.binary_search(&i).is_ok())
                        })
                        .cloned(),
                );
            }
        } else {
            candidate.workers[0].push(failure.event.clone());
        }
        let start = candidate
            .workers
            .iter()
            .filter_map(|v| v.first())
            .map(|e| e.start)
            .min()
            .unwrap_or_default();
        for events in &mut candidate.workers {
            let mut seen = std::collections::BTreeSet::new();
            for event in events {
                event.start -= start;
                candidate.duration = candidate
                    .duration
                    .max(Duration::from_nanos(event.start as u64));
                for key in event.keys() {
                    if seen.insert(key) && event.op != Op::Put && !event.absent {
                        candidate.seed.push(key);
                        candidate.bytes = candidate.bytes.saturating_add(size as u64);
                    }
                }
                candidate.bytes = candidate.bytes.saturating_add(event.bytes);
                *candidate.operations.entry(event.op).or_default() += 1;
            }
        }
        candidate
    }
}

async fn minimize(
    args: &Args,
    plan: &Plan,
    client: &Client,
    dataset: &Arc<Dataset>,
    failure: &Failure,
    detail: &mut serde_json::Value,
) -> Result<()> {
    let mut bytes = plan.bytes;
    let mut requests = plan.operations.values().sum::<u64>();
    let max = usize::from(args.minimize_window.unwrap_or(8));
    let anchor = failure.event.ordinal.unwrap_or(0);
    let after = failure
        .last_started
        .unwrap_or(anchor)
        .saturating_sub(anchor)
        .min(max - 1);
    let mut windows = (1..=max.min(anchor + 1))
        .map(|width| (anchor + 1 - width..=anchor).collect::<Vec<_>>())
        .chain(
            (1..=after)
                .map(|extra| (anchor.saturating_sub(max - extra - 1)..=anchor + extra).collect()),
        );
    let mut best: Option<Vec<usize>> = None;
    let mut remove = 0;
    let deadline = Instant::now() + Duration::from_secs(60);
    while !*STOP.borrow() {
        let selection = if let Some(indices) = &best {
            if indices.get(remove) == Some(&anchor) {
                remove += 1;
            }
            if remove >= indices.len() || indices.len() <= 2 {
                break;
            }
            let mut smaller = indices.clone();
            smaller.remove(remove);
            smaller
        } else if let Some(indices) = windows.next() {
            indices
        } else {
            break;
        };
        let width = selection.len();
        let candidate = Arc::new(plan.subset(failure, &selection, dataset.size));
        requests = requests.saturating_add(width as u64);
        bytes = bytes.saturating_add(candidate.bytes);
        if requests > args.max_requests as u64 || args.max_bytes.is_some_and(|cap| bytes > cap) {
            detail["isolation_skipped"] = "request or byte budget".into();
            break;
        }
        if candidate.duration >= deadline.saturating_duration_since(Instant::now()) {
            detail["isolation_skipped"] = "retry window exceeds remaining minute".into();
            break;
        }
        let result = candidate.execute(client, dataset).await;
        let repeated = result
            .as_ref()
            .err()
            .and_then(|e| e.downcast_ref::<Failure>());
        let reproduced = repeated.is_some_and(|other| {
            other.event.ordinal == failure.event.ordinal
                && other.event.key == failure.event.key
                && other.event.op == failure.event.op
                && other.actual == failure.actual
                && other.response.http_status == failure.response.http_status
        });
        if reproduced || best.is_none() {
            detail["isolation"] = serde_json::json!({"reproduced":reproduced,"seed_keys":candidate.seed,"workers":candidate.workers,
                "event_count":width,"failure":repeated});
        }
        detail["isolation"]["total_bytes_with_retries"] = bytes.into();
        detail["isolation"]["total_requests_with_retries"] = requests.into();
        engine::clean(client, dataset, false).await?;
        if reproduced {
            best = Some(selection);
        } else if best.is_some() {
            remove += 1;
        }
    }
    Ok(())
}

pub async fn run(args: Args) -> Result<()> {
    let mut dataset = open(&args.target)?;
    let plan = Arc::new(Plan::build(&args, &mut dataset)?);
    let expected_failures = plan
        .workers
        .iter()
        .flatten()
        .filter(|e| e.failure_status.is_some())
        .count();
    let mut report = serde_json::json!({"expected_failures":expected_failures,"operations":plan.operations, "seed_objects":plan.seed.len(),
        "objects":dataset.objects, "bytes_including_seed":plan.bytes, "speed":args.speed,
        "workers":plan.workers.len(), "last_arrival_s":plan.duration.as_secs_f64(), "seed":dataset.seed});
    if args.preview {
        println!("{report}");
        return Ok(());
    }
    if dataset.sse_c {
        dataset.customer_key = Some(crate::integrity::CustomerKey::from_env()?.into());
    }
    let dataset = Arc::new(dataset);
    let _interrupt = STOP.subscribe();
    let client = dataset.client().await?;
    let client = response::client(client);
    let (path, _lock) = init_run(
        args.target
            .parent()
            .context("target directory has no parent")?,
        &dataset,
    )?;
    let evidence = path.join("replay");
    std::fs::create_dir(&evidence)?;
    save(&evidence.join("events.json"), &plan.workers)?;
    let result = plan.execute(&client, &dataset).await;
    let mut cleanup = engine::clean(&client, &dataset, false).await;
    if let Err(error) = &result
        && let Some(failure) = error.downcast_ref::<Failure>()
    {
        let event = &failure.event;
        let mut detail = serde_json::json!({"agent":"local","seed":dataset.seed,"endpoint":dataset.endpoint,"region":dataset.region,
            "expected":{"success":event.failure_status.is_none(),"bytes":event.bytes,"http_status":event.failure_status},"failure":failure});
        let file = evidence.join("failure.json");
        save(&file, &detail)?;
        if args.minimize && cleanup.is_ok() && !*STOP.borrow() {
            cleanup = minimize(&args, &plan, &client, &dataset, failure, &mut detail).await;
            save(&file, &detail)?;
        }
    }
    report["cleaned"] = cleanup.is_ok().into();
    match &result {
        Ok(summary) => report["result"] = summary.clone(),
        Err(error) => report["failure"] = crate::diagnostic::clean(error.to_string()).into(),
    }
    save(&evidence.join("summary.json"), &report)?;
    println!("{report}");
    cleanup.with_context(|| format!("recover with s3anvil clean {}", path.display()))?;
    result.map(|_| ())
}
