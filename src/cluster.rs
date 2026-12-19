use crate::{
    Dataset, Existing, Load, Op,
    autoterm::{AutoTerm, Sample, Stability},
    engine, open,
    report::ResultFile,
};
use anyhow::{Context, Result, ensure};
use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Job {
    dataset: Dataset,
    op: Op,
    concurrency: usize,
    load: Load,
    shard: u64,
    shards: u64,
    protocol: u8,
}

const AGENT_PROTOCOL: u8 = 4;

fn send_sample(sample: Sample) -> bool {
    let result = (|| -> Result<()> {
        let mut output = io::stdout().lock();
        write!(output, "sample ")?;
        serde_json::to_writer(&mut output, &sample)?;
        writeln!(output)?;
        output.flush()?;
        Ok(())
    })();
    if let Err(error) = result {
        eprintln!("send agent sample: {error:#}");
        crate::STOP.send_replace(true);
        false
    } else {
        true
    }
}

fn read_steady_reports(
    peers: &mut [Peer],
    inputs: &Mutex<Vec<ChildStdin>>,
    load: Load,
) -> Vec<Result<ResultFile>> {
    let mut stability = Stability::new(load);
    let mut sent = false;
    let mut reports: Vec<_> = (0..peers.len()).map(|_| None).collect();
    while reports.iter().any(Option::is_none) {
        let mut combined = Sample {
            healthy: true,
            ..Sample::default()
        };
        let mut received = 0;
        for (peer, report) in peers
            .iter_mut()
            .zip(&mut reports)
            .filter(|(_, report)| report.is_none())
        {
            let mut line = String::new();
            match peer.output.read_line(&mut line) {
                Ok(_) if line.starts_with("sample ") => {
                    match serde_json::from_str::<Sample>(&line[7..]) {
                        Ok(sample) => {
                            combined.healthy &= sample.healthy;
                            combined.ops_s += sample.ops_s;
                            combined.bytes_s += sample.bytes_s;
                            received += 1;
                        }
                        Err(error) => *report = Some(Err(error).context("decode agent sample")),
                    }
                }
                Ok(_) => *report = Some(serde_json::from_str(&line).context("decode agent report")),
                Err(error) => *report = Some(Err(error).context("read agent result")),
            }
        }
        if !sent && received == peers.len() && !*crate::STOP.borrow() && stability.observe(combined)
        {
            for input in inputs.lock().unwrap().iter_mut() {
                if let Err(error) = writeln!(input, "stable") {
                    eprintln!("send steady stop to agent: {error}");
                }
            }
            sent = true;
        }
    }
    reports.into_iter().map(Option::unwrap).collect()
}

fn ready_message(dataset: &Dataset, op: Op, load: crate::Load) -> Result<String> {
    if load.signed_options {
        Ok(format!(
            "ready {}",
            crate::report::workload_fingerprint(dataset, op, load)?
        ))
    } else {
        Ok("ready".to_owned())
    }
}

pub async fn agent() -> Result<()> {
    let mut lines = std::io::stdin().lines();
    let job: Job = serde_json::from_str(&lines.next().context("missing job")??)?;
    ensure!(job.protocol == AGENT_PROTOCOL, "unsupported agent protocol");
    job.dataset.validate()?;
    let client = tokio::sync::OnceCell::new();
    let (release, released) = std::sync::mpsc::channel();
    let control = job.load.autoterm.then(|| Arc::new(AutoTerm::new()));
    let remote_autoterm = control.clone().map(|control| engine::RemoteAutoTerm {
        control,
        send_sample,
    });
    let ready_message = ready_message(&job.dataset, job.op, job.load)?;
    let ready = move || {
        println!("{ready_message}");
        std::io::stdout().flush()?;
        ensure!(
            lines.next().context("coordinator disconnected")?? == "start",
            "invalid start message"
        );
        drop(lines);
        std::thread::spawn(move || {
            let mut command = String::new();
            loop {
                match io::stdin().read_line(&mut command) {
                    Ok(n) if n != 0 && command.trim_end() == "stable" => {
                        let Some(control) = &control else { break };
                        control.stable.send_replace(true);
                        command.clear();
                    }
                    _ => break,
                }
            }
            crate::STOP.send_replace(true);
            let _ = release.send(());
        });
        Ok(())
    };
    let traces = job.load.trace.then(tempfile::tempdir).transpose()?;
    let mut result = engine::measure(
        &client,
        &job.dataset,
        job.op,
        job.concurrency,
        job.load,
        engine::Phase {
            partition: (job.shard, job.shards),
            output: traces
                .as_ref()
                .map_or_else(|| Path::new("."), |dir| dir.path()),
            remote_autoterm,
            ready,
        },
    )
    .await?;
    result.shard = Some(job.shard);
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, &result)?;
    if job.load.autoterm || traces.is_some() {
        writeln!(stdout)?;
        stdout.flush()?;
    }
    if let Some(traces) = traces {
        released.recv().context("lost trace transfer signal")?;
        send_traces(traces.path(), &mut stdout)?;
    }
    Ok(())
}

fn send_traces(dir: &Path, mut output: impl Write) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let mut file = File::open(&path)?;
        let size = file.metadata()?.len();
        ensure!(size > 0, "empty trace {}", path.display());
        output.write_all(&size.to_be_bytes())?;
        io::copy(&mut file, &mut output)?;
    }
    output.write_all(&0u64.to_be_bytes())?;
    output.flush()?;
    Ok(())
}

fn receive_traces(
    mut input: impl Read,
    dir: &Path,
    trace: Uuid,
    shard: usize,
    workers: usize,
) -> Result<()> {
    let mut file_index = 0;
    loop {
        let mut length = [0; 8];
        input
            .read_exact(&mut length)
            .context("read trace file length")?;
        let length = u64::from_be_bytes(length);
        if length == 0 {
            return Ok(());
        }
        ensure!(
            file_index < workers,
            "agent sent more trace files than workers"
        );
        let mut temporary = tempfile::NamedTempFile::new_in(dir)?;
        let copied = io::copy(&mut input.by_ref().take(length), &mut temporary)?;
        ensure!(
            copied == length,
            "truncated agent trace ({copied}/{length} bytes)"
        );
        temporary
            .persist_noclobber(dir.join(format!("trace-{trace}-{shard}-{file_index}.tsv.zst")))?;
        file_index += 1;
    }
}

struct Peer {
    child: Child,
    output: BufReader<ChildStdout>,
    workers: usize,
}

impl Drop for Peer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub fn coordinate(op: Op, args: Existing, agents: Vec<String>) -> Result<()> {
    let _lock = crate::lock(&args.run)?;
    let dataset = open(&args.run)?;
    coordinate_phase(&dataset, op, args, agents)
}

pub fn validate_hosts(agents: &[String]) -> Result<()> {
    for host in agents {
        ensure!(
            !host.is_empty()
                && !host.starts_with('-')
                && host
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"@._:-".contains(&c)),
            "invalid SSH host"
        );
    }
    Ok(())
}

pub fn agent_command(host: &str) -> Result<Command> {
    let command = if host == "local" {
        Command::new(std::env::current_exe()?)
    } else {
        let mut ssh = Command::new("ssh");
        ssh.args([
            "-T",
            "-o",
            "BatchMode=yes",
            "-o",
            "StrictHostKeyChecking=yes",
            "-o",
            "ConnectTimeout=10",
            "-o",
            "ServerAliveInterval=15",
            "-o",
            "ServerAliveCountMax=2",
            "--",
            host,
            "s3anvil",
        ]);
        ssh
    };
    Ok(command)
}

pub fn validate_phase(
    dataset: &Dataset,
    op: Op,
    load: Load,
    concurrency: usize,
    agents: &[String],
) -> Result<Option<u64>> {
    let count = agents.len();
    let scheduled = engine::validate_phase(dataset, op, load, concurrency, count as u64)?;
    ensure!(
        count > 0
            && count <= concurrency
            && (op.shared_object(dataset) || count as u64 <= dataset.objects)
            && count as u64 <= scheduled.unwrap_or(u64::MAX),
        "each agent needs at least one key, operation and worker"
    );
    validate_hosts(agents)?;
    if load.read_scope.is_some() || load.write_scope.is_some() {
        for shard in 0..count as u64 {
            load.scoped_keys(op, dataset, (shard, count as u64))?;
        }
    }
    Ok(scheduled)
}

pub fn coordinate_phase(
    dataset: &Dataset,
    op: Op,
    args: Existing,
    agents: Vec<String>,
) -> Result<()> {
    let collected = collect(dataset, op, args, agents)?;
    let result = collected.report;
    result.print()?;
    if result.clean_interruption() {
        return Err(anyhow::Error::new(crate::scenario::Interrupted)
            .context(format!("{} operations cancelled", result.cancelled)));
    }
    ensure!(
        result.first_error.is_none()
            && !result.interrupted
            && result.successful + result.missed == result.scheduled,
        "distributed phase incomplete: {} failed, {} cancelled, {} unaccounted",
        result.failed,
        result.cancelled,
        result
            .scheduled
            .saturating_sub(result.successful + result.failed + result.missed + result.cancelled)
    );
    Ok(())
}

pub struct Collected {
    pub file: PathBuf,
    pub report: ResultFile,
    pub complete: bool,
}

pub fn collect(
    dataset: &Dataset,
    op: Op,
    args: Existing,
    agents: Vec<String>,
) -> Result<Collected> {
    let scheduled = validate_phase(dataset, op, args.load, args.concurrency, &agents)?;
    let count = agents.len();
    let mut peers = Vec::new();
    for (i, host) in agents.iter().enumerate() {
        let mut command = agent_command(host)?;
        let mut child = command
            .arg("agent")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let output = BufReader::new(child.stdout.take().context("agent stdout")?);
        let workers = args.concurrency / count + usize::from(i < args.concurrency % count);
        let mut peer = Peer {
            child,
            output,
            workers,
        };
        let stdin = peer.child.stdin.as_mut().context("agent stdin")?;
        serde_json::to_writer(
            &mut *stdin,
            &Job {
                dataset: dataset.clone(),
                op,
                concurrency: workers,
                load: args.load,
                shard: i as u64,
                shards: count as u64,
                protocol: AGENT_PROTOCOL,
            },
        )?;
        writeln!(stdin)?;
        peers.push(peer);
    }
    let expected = ready_message(dataset, op, args.load)?;
    for (host, peer) in agents.iter().zip(&mut peers) {
        let mut ready = String::new();
        peer.output.read_line(&mut ready)?;
        ensure!(
            ready.trim_end() == expected,
            "agent {host} failed before start"
        );
    }
    ensure!(
        args.load.start_at.is_none_or(|at| at > chrono::Utc::now()),
        "scheduled start passed before all agents were ready"
    );
    let start = Instant::now();
    let mut inputs = Vec::new();
    for peer in &mut peers {
        let mut input = peer.child.stdin.take().context("agent stdin")?;
        writeln!(input, "start")?;
        inputs.push(input);
    }
    let inputs = Arc::new(Mutex::new(inputs));
    let cancelled_inputs = inputs.clone();
    let mut stop = crate::STOP.subscribe();
    let cancellation = tokio::spawn(async move {
        stop.wait_for(|stopped| *stopped).await.ok();
        cancelled_inputs.lock().unwrap().clear();
    });
    let trace = args.load.trace.then(Uuid::new_v4);
    let mut hist = Histogram::<u64>::new(3)?;
    let mut operations = crate::report::OperationLatencies::default();
    let mut first_bytes = args
        .load
        .first_metric()
        .is_some()
        .then(|| Histogram::<u64>::new(3))
        .transpose()?;
    let mut result = ResultFile {
        version: 1,
        shard: None,
        tool_version: env!("CARGO_PKG_VERSION").into(),
        dataset: dataset.id.clone(),
        workload_fingerprint: Some(crate::report::workload_fingerprint(dataset, op, args.load)?),
        size: dataset.size,
        objects: dataset.objects,
        agents: count as u64,
        min_size: dataset.min_size,
        minimum_payload_size: Some(dataset.minimum_size()),
        archive_class: dataset.archive_class,
        batch: dataset.batch,
        trace_id: trace.map(|id| id.to_string()),
        scheduled: scheduled.unwrap_or(0),
        missed: 0,
        started: 0,
        retried: 0,
        injected: 0,
        cancelled: 0,
        interrupted: false,
        stable: args.load.autoterm,
        load: args.load,
        op,
        concurrency: args.concurrency,
        successful: 0,
        failed: 0,
        bytes: 0,
        elapsed_s: 0.0,
        start_delay_us: None,
        phase_start_unix_us: None,
        agent_start_spread_us: None,
        first_error: None,
        latency_us: Vec::new(),
        operation_latency_us: Default::default(),
        upload_parts: None,
        first_byte_us: Vec::new(),
        first_object_us: Vec::new(),
        endpoints: Default::default(),
    };
    let reports = if args.load.autoterm {
        read_steady_reports(&mut peers, &inputs, args.load)
    } else {
        peers
            .iter_mut()
            .map(|peer| {
                if trace.is_some() {
                    let mut line = String::new();
                    peer.output
                        .read_line(&mut line)
                        .context("read agent report")?;
                    Ok::<_, anyhow::Error>(serde_json::from_str::<ResultFile>(&line)?)
                } else {
                    Ok(serde_json::from_reader::<_, ResultFile>(&mut peer.output)?)
                }
            })
            .collect()
    };
    result.elapsed_s = start.elapsed().as_secs_f64();
    let mut measured_s = 0.0f64;
    let interrupted = *crate::STOP.borrow();
    inputs.lock().unwrap().clear();
    cancellation.abort();
    let mut starts = Vec::with_capacity(count);
    let mut complete = true;
    for (shard, ((host, mut peer), report)) in agents.iter().zip(peers).zip(reports).enumerate() {
        let planned =
            scheduled.map(|total| args.load.shard_requests(total, shard as u64, count as u64));
        let report = report.and_then(|report| {
            ensure!(
                report.shard == Some(shard as u64)
                    && report.agents == count as u64
                    && report.concurrency == peer.workers,
                "agent returned the wrong shard or worker count for shard {shard}"
            );
            ensure!(
                report.dataset == result.dataset
                    && report.op == op
                    && report.load == args.load
                    && report.version == result.version
                    && report.size == result.size
                    && report.minimum_payload_size == result.minimum_payload_size
                    && report.objects == result.objects,
                "agent returned a report for a different workload"
            );
            ensure!(
                report.workload_fingerprint == result.workload_fingerprint,
                "agent returned different workload settings"
            );
            ensure!(
                report.elapsed_s.is_finite() && report.elapsed_s > 0.0,
                "agent returned an invalid duration"
            );
            ensure!(
                if report.stable {
                    args.load.autoterm && planned.is_none_or(|n| report.scheduled <= n)
                } else {
                    planned.is_none_or(|n| report.scheduled == n)
                },
                "agent returned an invalid schedule"
            );
            ensure!(
                report.unaccounted()? == 0,
                "agent returned unaccounted operations"
            );
            let first_byte = args
                .load
                .first_metric()
                .is_some()
                .then(|| report.first_histogram())
                .transpose()?;
            ensure!(
                op != Op::MultipartPut || report.successful == 0 || report.upload_parts.is_some(),
                "agent omitted upload part samples"
            );
            let (latencies, ops) = report.histograms()?;
            Ok((report, first_byte, latencies, ops))
        });
        let transfer = match (trace, &report) {
            (Some(id), Ok(_)) => {
                receive_traces(&mut peer.output, &args.run, id, shard, peer.workers)
            }
            (_, Ok(_)) => Ok(()),
            (_, Err(_)) => {
                let _ = peer.child.kill();
                Ok(())
            }
        };
        if transfer.is_err() {
            let _ = peer.child.kill();
        }
        let status = peer.child.wait()?;
        complete &= transfer.is_ok() && status.success() && report.is_ok();
        match report {
            Ok((r, first, latencies, ops)) if status.success() || trace.is_some() => {
                starts.extend(r.phase_start_unix_us);
                result.start_delay_us = result.start_delay_us.max(r.start_delay_us);
                measured_s = measured_s.max(r.elapsed_s);
                match planned {
                    None => result.scheduled += r.scheduled,
                    Some(n) if r.stable => result.scheduled -= n - r.scheduled,
                    Some(_) => {}
                }
                result.successful += r.successful;
                result.failed += r.failed;
                result.bytes = result
                    .bytes
                    .checked_add(r.bytes)
                    .context("agent byte count overflow")?;
                result.missed += r.missed;
                result.started += r.started;
                result.retried += r.retried;
                result.injected = result
                    .injected
                    .checked_add(r.injected)
                    .context("injected attempt overflow")?;
                result.cancelled += r.cancelled;
                result.interrupted |= r.interrupted;
                result.stable &= r.stable;
                if let Err(error) = transfer {
                    result
                        .first_error
                        .get_or_insert_with(|| format!("trace transfer from {host}: {error:#}"));
                } else if !status.success() {
                    result.first_error.get_or_insert_with(|| {
                        format!("agent {host} exited after its report ({status})")
                    });
                }
                result.first_error = result.first_error.or(r.first_error);
                for (endpoint, counts) in r.endpoints {
                    result.endpoints.entry(endpoint).or_default().add(counts)?;
                }
                hist.add(latencies)?;
                operations.add(ops)?;
                if let Some((total, sample)) = first_bytes.as_mut().zip(first) {
                    total.add(sample)?;
                }
            }
            Err(error) => {
                result.stable = false;
                result.first_error.get_or_insert_with(|| {
                    format!("read result from {host} ({status}): {error:#}")
                });
            }
            Ok(_) => {
                result.stable = false;
                result
                    .first_error
                    .get_or_insert_with(|| format!("agent {host} exited with {status}"));
            }
        }
    }
    if (args.load.influx
        || args.load.autoterm
        || args.load.cosbench_group.is_some()
        || args.load.live_keys.is_some()
        || args.load.start_at.is_some())
        && measured_s > 0.0
    {
        result.elapsed_s = measured_s;
    }
    if starts.len() == count {
        result.phase_start_unix_us = starts.iter().min().copied();
        if count > 1 {
            result.agent_start_spread_us = Some(
                starts
                    .iter()
                    .max()
                    .unwrap()
                    .abs_diff(*starts.iter().min().unwrap()),
            );
        }
    }
    if let Some(limit) = args.load.max_start_skew_ms
        && result
            .agent_start_spread_us
            .is_none_or(|us| us > u64::from(limit) * 1000)
    {
        complete = false;
        result
            .first_error
            .get_or_insert_with(|| format!("agent start skew unavailable or above {limit} ms"));
    }
    result.interrupted |= interrupted || *crate::STOP.borrow();
    result.first_error = result.first_error.map(crate::diagnostic::clean);
    result.stable &= !result.interrupted && result.first_error.is_none();
    result.latency_us = crate::report::buckets(hist);
    operations.store(&mut result);
    result.set_first_histogram(first_bytes);
    let file = args
        .run
        .join(format!("distributed-{op:?}-{}.json", uuid::Uuid::new_v4()));
    result.save_or_print(&file)?;
    Ok(Collected {
        file,
        report: result,
        complete,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncated_trace_leaves_no_visible_file() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut bytes = 5u64.to_be_bytes().to_vec();
        bytes.extend(b"abc");
        let error = receive_traces(bytes.as_slice(), dir.path(), Uuid::new_v4(), 0, 1)
            .expect_err("truncated trace was accepted");
        assert!(error.to_string().contains("truncated agent trace"));
        assert_eq!(fs::read_dir(dir.path())?.count(), 0);
        Ok(())
    }
}
