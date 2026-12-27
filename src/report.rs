pub mod trace;

use crate::{Dataset, Op};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, FixedOffset};
use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{Read, Write},
    path::Path,
};

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
pub struct EndpointCounts {
    pub successful: u64,
    pub failed: u64,
    pub bytes: u64,
}

impl EndpointCounts {
    pub fn record(&mut self, response: &Result<u64>) {
        match response {
            Ok(bytes) => {
                self.successful += 1;
                self.bytes += *bytes;
            }
            Err(_) => self.failed += 1,
        }
    }

    pub fn add(&mut self, other: Self) -> Result<()> {
        self.successful = self
            .successful
            .checked_add(other.successful)
            .context("endpoint success count overflow")?;
        self.failed = self
            .failed
            .checked_add(other.failed)
            .context("endpoint failure count overflow")?;
        self.bytes = self
            .bytes
            .checked_add(other.bytes)
            .context("endpoint byte count overflow")?;
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
pub struct ResultFile {
    pub version: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shard: Option<u64>,
    pub tool_version: String,
    pub dataset: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workload_fingerprint: Option<String>,
    pub op: Op,
    pub concurrency: usize,
    pub size: usize,
    #[serde(default)]
    pub objects: u64,
    #[serde(default)]
    pub agents: u64,
    #[serde(default)]
    pub trace_id: Option<String>,
    #[serde(default)]
    pub min_size: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minimum_payload_size: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_class: Option<crate::ArchiveClass>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch: Option<crate::batch::Batch>,
    pub scheduled: u64,
    #[serde(default)]
    pub missed: u64,
    pub started: u64,
    #[serde(default)]
    pub retried: u64,
    #[serde(default)]
    pub injected: u64,
    pub cancelled: u64,
    #[serde(default)]
    pub interrupted: bool,
    #[serde(default)]
    pub stable: bool,
    #[serde(default)]
    pub load: crate::Load,
    pub successful: u64,
    pub failed: u64,
    pub bytes: u64,
    pub elapsed_s: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_delay_us: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase_start_unix_us: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_start_spread_us: Option<u64>,
    #[serde(default, deserialize_with = "crate::diagnostic::read")]
    pub first_error: Option<String>,
    pub latency_us: Vec<(u64, u64)>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub operation_latency_us: BTreeMap<Op, Vec<(u64, u64)>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upload_parts: Option<PartTimes>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub first_byte_us: Vec<(u64, u64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub first_object_us: Vec<(u64, u64)>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub endpoints: BTreeMap<String, EndpointCounts>,
}

#[derive(Default)]
pub struct OperationLatencies {
    by_op: BTreeMap<Op, Histogram<u64>>,
    parts: Option<Histogram<u64>>,
}

#[derive(Serialize, Deserialize)]
pub struct PartTimes {
    successful: u64,
    latency_us: Vec<(u64, u64)>,
}

impl OperationLatencies {
    pub fn record(&mut self, op: Op, us: u64) -> Result<()> {
        let hist = match self.by_op.entry(op) {
            std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::btree_map::Entry::Vacant(e) => e.insert(Histogram::new(3)?),
        };
        hist.record(us)?;
        Ok(())
    }

    pub fn add(&mut self, other: Self) -> Result<()> {
        if let Some(parts) = other.parts {
            if let Some(total) = &mut self.parts {
                total.add(parts)?;
            } else {
                self.parts = Some(parts);
            }
        }
        for (op, hist) in other.by_op {
            if let Some(total) = self.by_op.get_mut(&op) {
                total.add(hist)?;
            } else {
                self.by_op.insert(op, hist);
            }
        }
        Ok(())
    }

    pub fn record_parts(&mut self, times: &[u64]) -> Result<()> {
        if self.parts.is_none() {
            self.parts = Some(Histogram::new(3)?);
        }
        let hist = self.parts.as_mut().unwrap();
        for &us in times {
            hist.record(us)?;
        }
        Ok(())
    }

    pub fn store(self, result: &mut ResultFile) {
        result.operation_latency_us = self
            .by_op
            .into_iter()
            .map(|(op, h)| (op, buckets(h)))
            .collect();
        result.upload_parts = self.parts.map(|h| PartTimes {
            successful: h.len(),
            latency_us: buckets(h),
        });
    }
}

pub fn buckets(histogram: Histogram<u64>) -> Vec<(u64, u64)> {
    histogram
        .iter_recorded()
        .map(|bucket| (bucket.value_iterated_to(), bucket.count_at_value()))
        .collect()
}

pub fn workload_fingerprint(d: &Dataset, op: Op, load: crate::Load) -> Result<String> {
    let settings = serde_json::json!({
        "seed": d.seed, "zero_payload": d.zero_payload, "size_weights": d.size_weights,
        "seed_objects": d.seed_objects, "bucket_count": d.bucket_count(), "read_only": d.read_only(),
        "checksum": d.checksum, "sse_s3": d.sse_s3, "sse_c": d.sse_c, "anonymous": d.anonymous,
        "directory_bucket": d.has_directory_bucket(), "zip": d.zip, "iceberg_views": d.iceberg_views,
        "observe_peer": d.observe_endpoint.is_some(), "select": d.select_query,
        "parts": matches!(op, Op::Multipart | Op::MultipartPut)
            .then(|| (d.minimum_part_size(), d.maximum_part_size())),
        "cors": (op == Op::Options).then_some((d.cors_origin.as_deref(), d.cors_method)),
    });
    let mut digest = Sha256::new();
    digest.update(settings.to_string().as_bytes());
    if let Some(group) = crate::cosbench::Group::resolve(d, op, load)? {
        digest.update(b"cosbench");
        digest.update(serde_json::to_vec(group)?);
    }
    if d.random_size {
        digest.update(b"random_size");
    }
    if let Some(name) = &d.interface {
        digest.update(b"interface");
        digest.update(name.as_bytes());
    }
    if let Some(pattern) = &d.key_pattern {
        digest.update(b"key_pattern");
        digest.update(serde_json::to_vec(pattern)?);
    }
    if let Some(count) = d.worker_prefixes {
        digest.update(b"worker_prefixes");
        digest.update(count.to_le_bytes());
    }
    for object in &d.existing_objects {
        digest.update((object.size as u64).to_le_bytes());
        if let Some(version) = &object.version_id {
            for value in [&object.key, version] {
                digest.update((value.len() as u64).to_le_bytes());
                digest.update(value.as_bytes());
            }
        }
    }
    if let Some(key) = &d.sse_kms_key_id {
        digest.update(b"\0sse_kms_key_id\0");
        digest.update(key.as_bytes());
    }
    if load.s3tester_legacy {
        digest.update(b"s3tester_legacy");
    }
    if load.signed_options {
        digest.update(b"signed_options");
        digest.update(serde_json::to_vec(&crate::wire::options::Options::read()?)?);
    }
    Ok(crate::wire::hex(&digest.finalize()))
}

fn compatible_settings(a: &Option<String>, b: &Option<String>) -> bool {
    a.is_none() || b.is_none() || a == b
}

impl ResultFile {
    pub fn clean_interruption(&self) -> bool {
        self.interrupted
            && self.first_error.is_none()
            && self.failed == 0
            && self
                .successful
                .checked_add(self.missed)
                .and_then(|count| count.checked_add(self.cancelled))
                == Some(self.scheduled)
    }

    fn validate_labels(&self) -> Result<()> {
        for label in [&self.dataset, &self.tool_version]
            .into_iter()
            .chain(&self.trace_id)
            .chain(&self.workload_fingerprint)
            .chain(self.endpoints.keys())
        {
            ensure!(
                !crate::diagnostic::sensitive(label),
                "sensitive result label"
            );
        }
        Ok(())
    }

    fn rate(&self) -> Result<f64> {
        self.validate_labels()?;
        ensure!(
            self.version == 1 && self.elapsed_s.is_finite() && self.elapsed_s > 0.0,
            "invalid result"
        );
        Ok(self.successful as f64 / self.elapsed_s)
    }

    fn validate_bytes(&self, operations: &OperationLatencies) -> Result<()> {
        if !self.endpoints.is_empty() {
            let mut total = EndpointCounts::default();
            for counts in self.endpoints.values() {
                total.add(*counts)?;
            }
            ensure!(
                (total.successful, total.failed, total.bytes)
                    == (self.successful, self.failed, self.bytes),
                "endpoint counts disagree with completed operations or bytes"
            );
        }
        let Some(min) = self.minimum_payload_size else {
            return Ok(());
        };
        ensure!(min <= self.size, "invalid minimum payload size");
        let bytes = |size: usize, upper: bool| {
            let payload = |op| match op {
                Op::Put | Op::Get | Op::MultipartPut => Some(size),
                Op::Scan => size.checked_mul(if upper { 100 } else { 1 }),
                Op::Update => size.checked_mul(2),
                Op::ReadModifyWrite => size.checked_mul(3),
                Op::Range if self.load.random_range => Some(if upper { size } else { 1 }),
                Op::Range => Some(
                    self.load
                        .byte_range
                        .map_or_else(|| size.div_ceil(2), |range| range.select(0).len()),
                ),
                Op::Stat | Op::List | Op::ListScan | Op::Delete | Op::Copy => Some(0),
                _ => None,
            };
            if operations.by_op.is_empty() {
                return Some(payload(self.op)? as u128 * u128::from(self.successful));
            }
            operations
                .by_op
                .iter()
                .try_fold(0u128, |total, (&op, hist)| {
                    Some(total + payload(op)? as u128 * u128::from(hist.len()))
                })
        };
        if let (Some(low), Some(high)) = (bytes(min, false), bytes(self.size, true)) {
            ensure!(
                (low..=high).contains(&u128::from(self.bytes)),
                "completed bytes outside expected range {low}..={high}"
            );
        }
        Ok(())
    }

    pub fn histograms(&self) -> Result<(Histogram<u64>, OperationLatencies)> {
        ensure!(
            self.latency_us
                .iter()
                .try_fold(0u64, |sum, (_, n)| sum.checked_add(*n))
                == Some(self.successful),
            "histogram count disagrees with successful operations"
        );
        let mut hist = Histogram::new(3)?;
        for &(us, n) in &self.latency_us {
            hist.record_n(us, n)?;
        }
        let mut operations = OperationLatencies::default();
        if !self.operation_latency_us.is_empty() {
            let mut combined = Histogram::<u64>::new(3)?;
            for (&op, samples) in &self.operation_latency_us {
                let allowed = match self.op {
                    Op::Mixed => self
                        .load
                        .mixed_weights()
                        .weights()
                        .iter()
                        .any(|&(kind, n)| {
                            self.load.ycsb.map_or(kind, |profile| profile.label(kind)) == op
                                && n > 0
                        }),
                    Op::VersionedMixed => {
                        matches!(op, Op::Get | Op::Put | Op::Stat | Op::Delete)
                            && self.load.mix.is_none_or(|mix| {
                                mix.weights().iter().any(|&(kind, n)| kind == op && n > 0)
                            })
                    }
                    Op::CatalogMixed => matches!(op, Op::CatalogRead | Op::CatalogCommits),
                    _ => false,
                };
                ensure!(allowed, "unexpected operation {op:?} in latency histogram");
                let mut part = Histogram::<u64>::new(3)?;
                for &(us, n) in samples {
                    ensure!(
                        n <= self.successful - combined.len(),
                        "too many operation samples"
                    );
                    part.record_n(us, n)?;
                    combined.record_n(us, n)?;
                }
                operations.by_op.insert(op, part);
            }
            ensure!(
                combined == hist,
                "operation histograms disagree with total latency"
            );
        }
        if let Some(times) = &self.upload_parts {
            ensure!(
                self.op == Op::MultipartPut
                    && times.successful >= self.successful
                    && times.successful
                        <= self
                            .successful
                            .saturating_mul(crate::MAX_MULTIPART_PARTS as u64),
                "invalid upload part count"
            );
            let mut parts = Histogram::new(3)?;
            for &(us, n) in &times.latency_us {
                ensure!(
                    n <= times.successful - parts.len(),
                    "too many upload part samples"
                );
                parts.record_n(us, n)?;
            }
            ensure!(
                parts.len() == times.successful,
                "upload part histogram count mismatch"
            );
            operations.parts = Some(parts);
        }
        self.validate_bytes(&operations)?;
        Ok((hist, operations))
    }

    fn same_workload(&self, other: &Self) -> bool {
        self.op == other.op
            && self.min_size == other.min_size
            && self.archive_class == other.archive_class
            && self.batch == other.batch
            && self.load == other.load
            && self.size == other.size
            && self.objects == other.objects
            && self.agents == other.agents
            && self.concurrency == other.concurrency
            && self.endpoints.len() == other.endpoints.len()
            && (self.load.duration().is_some() || self.scheduled == other.scheduled)
    }

    pub fn set_first_histogram(&mut self, hist: Option<Histogram<u64>>) {
        if let Some(hist) = hist {
            if self.load.first_object {
                self.first_object_us = buckets(hist);
            } else {
                self.first_byte_us = buckets(hist);
            }
        }
    }

    pub fn first_histogram(&self) -> Result<Histogram<u64>> {
        let samples = if self.load.first_object {
            &self.first_object_us
        } else {
            &self.first_byte_us
        };
        let count = samples
            .iter()
            .try_fold(0u64, |sum, (_, n)| sum.checked_add(*n))
            .context("timing count overflow")?;
        if self.load.first_object {
            ensure!(
                count == self.successful,
                "first-object samples disagree with successful listings"
            );
        } else {
            ensure!(
                count <= self.successful,
                "too many first-byte samples for successful operations"
            );
        }
        let mut hist = Histogram::new(3)?;
        for &(us, n) in samples {
            hist.record_n(us, n)?;
        }
        Ok(hist)
    }

    pub fn unaccounted(&self) -> Result<u64> {
        ensure!(
            self.injected <= self.started.saturating_add(self.retried)
                && (self.load.fault.is_some() || self.injected == 0),
            "invalid injected attempt count"
        );
        let completed = self
            .successful
            .checked_add(self.failed)
            .context("operation count overflow")?;
        let accounted = completed
            .checked_add(self.missed)
            .and_then(|n| n.checked_add(self.cancelled))
            .context("operation count overflow")?;
        ensure!(
            completed <= self.started && self.started <= self.scheduled.saturating_sub(self.missed),
            "invalid started operation count"
        );
        self.scheduled
            .checked_sub(accounted)
            .context("accounted operations exceed scheduled operations")
    }

    pub fn summary(&self) -> Result<serde_json::Value> {
        let (hist, operations) = self.histograms()?;
        let unaccounted = self.unaccounted()?;
        let completed = self.successful + self.failed;
        let mut summary = serde_json::json!({
            "op":self.op, "trace_id":self.trace_id, "endpoints":self.endpoints, "successful":self.successful,
            "failed":self.failed, "unaccounted":unaccounted, "scheduled":self.scheduled,
            "missed":self.missed, "started":self.started, "completed":completed,
            "cancelled":self.cancelled, "interrupted":self.interrupted, "stable":self.stable,
            "elapsed_s":self.elapsed_s, "retried":self.retried, "injected":self.injected, "bytes":self.bytes,
            "ops_s":self.rate()?, "MiB_s":self.bytes as f64 / 1048576.0 / self.elapsed_s,
            "first_error":self.first_error
        });
        let latencies = |h: &Histogram<u64>| {
            let quantile = |q| (!h.is_empty()).then(|| h.value_at_quantile(q));
            serde_json::json!({"successful":h.len(),"p50_us":quantile(0.5),"p95_us":quantile(0.95),"p99_us":quantile(0.99)})
        };
        let totals = latencies(&hist);
        for name in ["p50_us", "p95_us", "p99_us"] {
            summary[name] = totals[name].clone();
        }
        if let Some(h) = operations.parts {
            summary["upload_parts"] = latencies(&h);
        }
        if !operations.by_op.is_empty() {
            let by_op = operations
                .by_op
                .iter()
                .map(|(op, h)| (op, latencies(h)))
                .collect::<BTreeMap<_, _>>();
            summary["by_op"] = serde_json::to_value(by_op)?;
        }
        if let Some(metric) = self.load.first_metric() {
            let first = self.first_histogram()?;
            summary[metric] = serde_json::json!({
                "samples": first.len(),
                "p95_us": (!first.is_empty()).then(|| first.value_at_quantile(0.95)),
                "p99_us": (!first.is_empty()).then(|| first.value_at_quantile(0.99)),
            });
        }
        if let Some(at) = self.phase_start_unix_us {
            summary["phase_start_unix_us"] = at.into();
        }
        if let Some(spread) = self.agent_start_spread_us {
            summary["agent_start_spread_us"] = spread.into();
        }
        if let Some(delay) = self.start_delay_us {
            summary["start_delay_us"] = delay.into();
        }
        Ok(summary)
    }

    pub fn save_or_print(&self, file: &Path) -> Result<()> {
        let saved = crate::save(file, self);
        if saved.is_err() {
            self.print()?;
        }
        saved
    }

    pub fn print(&self) -> Result<()> {
        // `s3anvil bench put ... | head -n 1` has its run ID by now and closed the pipe.
        match writeln!(std::io::stdout(), "{}", self.summary()?) {
            Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => Ok(()),
            written => Ok(written?),
        }
    }

    pub fn influx_line(&self, timestamp: u128) -> Result<String> {
        let timestamp =
            i64::try_from(timestamp).context("InfluxDB timestamp exceeds signed nanoseconds")?;
        let summary = self.summary()?;
        let dataset = crate::influx::tag(&self.dataset)?;
        let op = crate::influx::tag(summary["op"].as_str().context("missing operation name")?)?;
        let counters = [
            "bytes",
            "successful",
            "failed",
            "started",
            "missed",
            "cancelled",
            "scheduled",
            "retried",
            "injected",
            "unaccounted",
            "p95_us",
            "p99_us",
        ];
        let mut fields: Vec<_> = counters
            .iter()
            .filter(|&&name| !summary[name].is_null())
            .map(|name| format!("{name}={}u", summary[name]))
            .collect();
        fields.extend(
            ["elapsed_s", "ops_s", "interrupted", "stable"]
                .iter()
                .map(|name| format!("{name}={}", summary[name])),
        );
        Ok(format!(
            "s3anvil,dataset={dataset},op={op} {} {timestamp}\n",
            fields.join(",")
        ))
    }
}

#[derive(clap::Args)]
pub struct CompareLimits {
    #[arg(long, value_parser = positive_ratio, help = "Minimum candidate-to-baseline throughput ratio")]
    min_throughput_ratio: Option<f64>,
    #[arg(long, value_parser = positive_ratio, help = "Maximum candidate-to-baseline p99 latency ratio")]
    max_p99_ratio: Option<f64>,
    #[arg(long, value_parser = positive_ratio, help = "Maximum candidate-to-baseline first-byte p99 ratio")]
    max_ttfb_p99_ratio: Option<f64>,
}

fn positive_ratio(value: &str) -> std::result::Result<f64, &'static str> {
    value
        .parse::<f64>()
        .ok()
        .filter(|n| n.is_finite() && *n > 0.0)
        .ok_or("expected a finite positive ratio")
}

pub fn compare(a: ResultFile, b: ResultFile, limits: CompareLimits) -> Result<()> {
    ensure!(a.same_workload(&b), "incompatible workloads");
    ensure!(
        compatible_settings(&a.workload_fingerprint, &b.workload_fingerprint),
        "datasets have different workload settings"
    );
    ensure!(
        !a.interrupted
            && !b.interrupted
            && a.first_error.is_none()
            && b.first_error.is_none()
            && a.unaccounted()? == 0
            && b.unaccounted()? == 0
            && a.failed == 0
            && b.failed == 0
            && a.successful == a.scheduled
            && b.successful == b.scheduled
            && a.successful > 0,
        "incomplete workload"
    );
    let (a_rate, b_rate) = (a.rate()?, b.rate()?);
    let rate_ratio = b_rate / a_rate;
    ensure!(
        a_rate.is_finite() && b_rate.is_finite() && rate_ratio.is_finite(),
        "invalid throughput ratio"
    );
    let (a_hist, a_ops) = a.histograms()?;
    let (b_hist, b_ops) = b.histograms()?;
    let (a_p99, b_p99) = (
        a_hist.value_at_quantile(0.99),
        b_hist.value_at_quantile(0.99),
    );
    let mut summary = serde_json::json!({
        "baseline_ops_s": a_rate, "candidate_ops_s": b_rate, "throughput_ratio": rate_ratio,
        "baseline_p95_us": a_hist.value_at_quantile(0.95), "candidate_p95_us": b_hist.value_at_quantile(0.95),
        "baseline_p99_us": a_p99, "candidate_p99_us": b_p99,
        "p99_ratio": (a_p99 != 0).then_some(b_p99 as f64 / a_p99 as f64),
        "workload_settings_checked": a.workload_fingerprint.is_some() && b.workload_fingerprint.is_some(),
    });
    let compare_samples = |before: &Histogram<u64>, after: &Histogram<u64>| {
        let baseline = before.value_at_quantile(0.99);
        let candidate = after.value_at_quantile(0.99);
        serde_json::json!({
            "baseline_samples": before.len(), "candidate_samples": after.len(),
            "baseline_p99_us": baseline, "candidate_p99_us": candidate,
            "p99_ratio": (baseline != 0).then_some(candidate as f64 / baseline as f64),
        })
    };
    let mut by_op = BTreeMap::new();
    for (op, before) in &a_ops.by_op {
        if let Some(after) = b_ops.by_op.get(op) {
            by_op.insert(op, compare_samples(before, after));
        }
    }
    if !by_op.is_empty() {
        summary["by_op"] = serde_json::to_value(by_op)?;
    }
    if let Some((before, after)) = a_ops.parts.zip(b_ops.parts) {
        summary["upload_parts"] = compare_samples(&before, &after);
    }
    let first_bytes = if let Some(metric) = a.load.first_metric() {
        let (a_first, b_first) = (a.first_histogram()?, b.first_histogram()?);
        if !a_first.is_empty() && !b_first.is_empty() {
            let (before, after) = (
                a_first.value_at_quantile(0.99),
                b_first.value_at_quantile(0.99),
            );
            summary[metric] = compare_samples(&a_first, &b_first);
            Some((before, after))
        } else {
            None
        }
    } else {
        None
    };
    println!("{summary}");
    if let Some(minimum) = limits.min_throughput_ratio {
        ensure!(
            rate_ratio >= minimum,
            "throughput ratio {rate_ratio:.4} is below {minimum}"
        );
    }
    if let Some(maximum) = limits.max_p99_ratio {
        ensure!(
            b_p99 as f64 <= a_p99 as f64 * maximum,
            "p99 latency {b_p99} µs exceeds {maximum} × {a_p99} µs"
        );
    }
    if let Some(maximum) = limits.max_ttfb_p99_ratio {
        ensure!(
            a.load.ttfb,
            "first-byte limit requires samples from both runs"
        );
        let (before, after) =
            first_bytes.context("first-byte limit requires samples from both runs")?;
        ensure!(
            after as f64 <= before as f64 * maximum,
            "first-byte p99 {after} µs exceeds {maximum} × {before} µs"
        );
    }
    Ok(())
}

pub fn merge(paths: &[std::path::PathBuf]) -> Result<()> {
    let (first, rest) = paths.split_first().context("missing result files")?;
    let mut result: ResultFile = crate::read(first)?;
    result.rate()?;
    result.unaccounted()?;
    let mut total_scheduled = result.scheduled;
    let (mut histogram, mut operations) = result.histograms()?;
    let mut complete_parts = result.successful == 0 || result.upload_parts.is_some();
    let mut complete_operations = result.successful == 0 || !result.operation_latency_us.is_empty();
    let mut fingerprint = result.workload_fingerprint.clone();
    let mut complete_settings = fingerprint.is_some();
    let mut first_bytes = result
        .load
        .first_metric()
        .is_some()
        .then(|| result.first_histogram())
        .transpose()?;
    for path in rest {
        let sample: ResultFile = crate::read(path)?;
        sample.rate()?;
        sample.unaccounted()?;
        ensure!(
            result.same_workload(&sample)
                && result.dataset == sample.dataset
                && result.tool_version == sample.tool_version
                && compatible_settings(&fingerprint, &sample.workload_fingerprint),
            "incompatible result {}",
            path.display()
        );
        complete_settings &= sample.workload_fingerprint.is_some();
        if fingerprint.is_none() {
            fingerprint.clone_from(&sample.workload_fingerprint);
        }
        let (hist, ops) = sample.histograms()?;
        histogram.add(hist)?;
        complete_parts &= sample.successful == 0 || sample.upload_parts.is_some();
        complete_operations &= sample.successful == 0 || !sample.operation_latency_us.is_empty();
        operations.add(ops)?;
        if let Some(first_bytes) = &mut first_bytes {
            first_bytes.add(sample.first_histogram()?)?;
        }
        for (total, count) in [
            (&mut result.started, sample.started),
            (&mut result.retried, sample.retried),
            (&mut result.injected, sample.injected),
            (&mut total_scheduled, sample.scheduled),
            (&mut result.successful, sample.successful),
            (&mut result.failed, sample.failed),
            (&mut result.cancelled, sample.cancelled),
            (&mut result.missed, sample.missed),
            (&mut result.bytes, sample.bytes),
        ] {
            *total = total
                .checked_add(count)
                .context("merged counter overflow")?;
        }
        result.first_error = result.first_error.or(sample.first_error);
        result.interrupted |= sample.interrupted;
        result.stable &= sample.stable;
        if sample.minimum_payload_size != result.minimum_payload_size {
            result.minimum_payload_size = None;
        }
        result.start_delay_us = result.start_delay_us.max(sample.start_delay_us);
        result.agent_start_spread_us = result
            .agent_start_spread_us
            .zip(sample.agent_start_spread_us)
            .map(|(a, b)| a.max(b));
        result.elapsed_s += sample.elapsed_s;
        for (endpoint, counts) in sample.endpoints {
            result
                .endpoints
                .get_mut(&endpoint)
                .context("incompatible endpoints")?
                .add(counts)?;
        }
    }
    result.scheduled = total_scheduled;
    ensure!(result.elapsed_s.is_finite(), "merged duration overflow");
    result.trace_id = None;
    result.phase_start_unix_us = None;
    result.workload_fingerprint = fingerprint.filter(|_| complete_settings);
    result.latency_us = buckets(histogram);
    if !complete_operations {
        operations.by_op.clear();
    }
    if !complete_parts {
        operations.parts = None;
    }
    operations.store(&mut result);
    result.set_first_histogram(first_bytes);
    serde_json::to_writer(std::io::stdout().lock(), &result)?;
    println!();
    Ok(())
}

#[derive(Deserialize)]
struct WarpRow {
    #[serde(default)]
    file: Option<String>,
    #[serde(default)]
    idx: Option<u64>,
    #[serde(default)]
    endpoint: String,
    #[serde(default)]
    client_id: String,
    op: String,
    n_objects: u64,
    bytes: u64,
    error: String,
    duration_ns: u64,
    start: DateTime<FixedOffset>,
    end: DateTime<FixedOffset>,
    #[serde(default)]
    first_byte: Option<DateTime<FixedOffset>>,
    #[serde(default)]
    last_byte: Option<DateTime<FixedOffset>>,
}

impl WarpRow {
    fn ttfb(&self) -> Result<Option<u64>> {
        let Some(at) = self.last_byte.or(self.first_byte) else {
            return Ok(None);
        };
        ensure!(
            (self.start..=self.end).contains(&at),
            "Warp byte timestamp is outside the operation"
        );
        let duration = if self.last_byte.is_some() {
            self.end - at
        } else {
            at - self.start
        };
        Ok(Some(
            duration
                .num_nanoseconds()
                .context("Warp byte timing overflow")? as u64,
        ))
    }
}

fn warp_failure(message: &str) -> &'static str {
    for word in message.split(|ch: char| !ch.is_ascii_alphanumeric()) {
        match word {
            "AccessDenied" | "InvalidAccessKeyId" | "SignatureDoesNotMatch" => {
                return "authorization";
            }
            "NoSuchKey" | "NoSuchBucket" | "NoSuchVersion" => return "missing",
            "SlowDown" => return "throttled",
            "BadDigest" => return "checksum",
            "PreconditionFailed" => return "precondition",
            "InternalError" | "ServiceUnavailable" => return "server",
            "RequestTimeout" => return "timeout",
            _ => {}
        }
    }
    let lower = message.to_ascii_lowercase();
    if lower.contains("timeout") || lower.contains("deadline exceeded") {
        "timeout"
    } else if lower.contains("connection refused") || lower.contains("connection reset") {
        "connection"
    } else {
        "other"
    }
}

struct WarpRawTotals {
    error_counts: BTreeMap<&'static str, u64>,
    latency: Histogram<u64>,
    first_byte: Histogram<u64>,
    bytes: u64,
    objects: u64,
    errors: u64,
    start: DateTime<FixedOffset>,
    end: DateTime<FixedOffset>,
}

pub(crate) fn warp_input(path: &Path) -> Result<Box<dyn Read>> {
    let file = File::open(path).with_context(|| path.display().to_string())?;
    if path.extension().is_some_and(|s| s == "zst") {
        Ok(Box::new(zstd::Decoder::new(file)?))
    } else {
        Ok(Box::new(file))
    }
}

pub(crate) fn is_warp_aggregate(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.ends_with(".json") || name.ends_with(".json.zst"))
}

pub fn warp(path: &Path) -> Result<()> {
    let source = warp_input(path)?;
    if is_warp_aggregate(path) {
        return warp_aggregate(source);
    }
    let mut groups = BTreeMap::new();
    let mut reader = csv::ReaderBuilder::new()
        .delimiter(b'\t')
        .comment(Some(b'#'))
        .from_reader(source);
    for row in reader.deserialize::<WarpRow>() {
        let row = row?;
        let ttfb = if row.error.is_empty() {
            row.ttfb()?
        } else {
            None
        };
        ensure!(
            !crate::diagnostic::sensitive(&row.op),
            "sensitive Warp operation label"
        );
        let totals = groups.entry(row.op).or_insert_with(|| WarpRawTotals {
            error_counts: BTreeMap::new(),
            latency: Histogram::<u64>::new(3).unwrap(),
            first_byte: Histogram::<u64>::new(3).unwrap(),
            bytes: 0,
            objects: 0,
            errors: 0,
            start: row.start,
            end: row.end,
        });
        totals.start = totals.start.min(row.start);
        totals.end = totals.end.max(row.end);
        if row.error.is_empty() {
            totals.latency.record(row.duration_ns)?;
            if let Some(ttfb) = ttfb {
                totals.first_byte.record(ttfb)?;
            }
            totals.bytes = totals
                .bytes
                .checked_add(row.bytes)
                .context("byte count overflow")?;
            totals.objects = totals
                .objects
                .checked_add(row.n_objects)
                .context("object count overflow")?;
        } else {
            totals.errors += 1;
            *totals
                .error_counts
                .entry(warp_failure(&row.error))
                .or_default() += 1;
        }
    }
    ensure!(!groups.is_empty(), "empty Warp trace");
    for (op, totals) in groups {
        let mut summary = serde_json::json!({"op":op,"successful":totals.latency.len(),"failed":totals.errors,"objects":totals.objects,"bytes":totals.bytes,"start":totals.start.to_rfc3339(),"end":totals.end.to_rfc3339(),"p95_ns":(!totals.latency.is_empty()).then(||totals.latency.value_at_quantile(0.95)),"p99_ns":(!totals.latency.is_empty()).then(||totals.latency.value_at_quantile(0.99))});
        if totals.errors > 0 {
            summary["error_counts"] = serde_json::to_value(totals.error_counts)?;
        }
        if !totals.first_byte.is_empty() {
            summary["ttfb"] = serde_json::json!({"samples":totals.first_byte.len(),"p95_ns":totals.first_byte.value_at_quantile(0.95),"p99_ns":totals.first_byte.value_at_quantile(0.99)});
        }
        println!("{summary}");
    }
    Ok(())
}

#[derive(Deserialize)]
struct WarpAggregate {
    v: u32,
    #[serde(rename = "final")]
    finished: bool,
    by_op_type: BTreeMap<String, WarpTotals>,
}

#[derive(Deserialize)]
struct WarpTotals {
    total_requests: u64,
    total_errors: u64,
    total_objects: u64,
    total_bytes: u64,
    start_time: DateTime<FixedOffset>,
    end_time: DateTime<FixedOffset>,
}

fn warp_aggregate(source: impl Read) -> Result<()> {
    let report: WarpAggregate = serde_json::from_reader(source)?;
    ensure!(
        report.v == 2 && !report.by_op_type.is_empty(),
        "unsupported or empty Warp aggregate"
    );
    for (op, t) in report.by_op_type {
        ensure!(
            !crate::diagnostic::sensitive(&op),
            "sensitive Warp operation label"
        );
        let successful = t
            .total_requests
            .checked_sub(t.total_errors)
            .context("errors exceed requests")?;
        println!(
            "{}",
            serde_json::json!({"op":op,"final":report.finished,"successful":successful,"failed":t.total_errors,"objects":t.total_objects,"bytes":t.total_bytes,"start":t.start_time.to_rfc3339(),"end":t.end_time.to_rfc3339()})
        );
    }
    Ok(())
}
