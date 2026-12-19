use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::PathBuf;

type Time = DateTime<Utc>;
type Groups = BTreeMap<String, Group>;
type Rates = BTreeMap<String, Throughput>;

#[derive(Serialize, Deserialize)]
struct Capture {
    v: u32,
    #[serde(rename = "final")]
    finished: bool,
    #[serde(default)]
    commandline: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    warp_version: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    warp_commit: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    warp_date: String,
    total: Group,
    by_op_type: Groups,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    by_host: Groups,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    by_obj_log_2_size: Groups,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    by_client: Groups,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    by_category: Groups,
}

#[derive(Serialize, Deserialize)]
#[serde(default)]
struct Group {
    #[serde(rename = "Title")]
    title: String,
    total_requests: u64,
    total_objects: u64,
    total_errors: u64,
    total_bytes: u64,
    concurrency: u64,
    start_time: Time,
    end_time: Time,
    #[serde(deserialize_with = "errors")]
    first_errors: Vec<String>,
    #[serde(deserialize_with = "nullable")]
    hosts: BTreeSet<String>,
    #[serde(deserialize_with = "nullable")]
    clients: BTreeSet<String>,
    throughput: Throughput,
    #[serde(deserialize_with = "nullable")]
    throughput_by_host: Rates,
    #[serde(deserialize_with = "nullable")]
    throughput_by_client: Rates,
    #[serde(deserialize_with = "nullable")]
    requests_by_client: BTreeMap<String, Vec<serde_json::Value>>,
}

impl Default for Group {
    fn default() -> Self {
        Self {
            title: String::new(),
            total_requests: 0,
            total_objects: 0,
            total_errors: 0,
            total_bytes: 0,
            concurrency: 0,
            start_time: zero_time(),
            end_time: zero_time(),
            first_errors: Vec::new(),
            hosts: BTreeSet::new(),
            clients: BTreeSet::new(),
            throughput: Throughput::default(),
            throughput_by_host: BTreeMap::new(),
            throughput_by_client: BTreeMap::new(),
            requests_by_client: BTreeMap::new(),
        }
    }
}

fn nullable<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

fn errors<'de, D: Deserializer<'de>>(input: D) -> std::result::Result<Vec<String>, D::Error> {
    let messages: Vec<String> = nullable(input)?;
    Ok(messages.into_iter().map(crate::diagnostic::clean).collect())
}

fn zero_time() -> Time {
    chrono::NaiveDate::from_ymd_opt(1, 1, 1)
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
}

#[derive(Serialize, Deserialize)]
struct Throughput {
    #[serde(default = "zero_time")]
    start_time: Time,
    #[serde(default = "zero_time")]
    end_time: Time,
    #[serde(default)]
    errors: u64,
    #[serde(default)]
    measure_duration_millis: i64,
    #[serde(default)]
    bytes: f64,
    #[serde(default)]
    objects: f64,
    #[serde(default)]
    ops: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    op_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    segmented: Option<Segmented>,
}

impl Default for Throughput {
    fn default() -> Self {
        Self {
            start_time: zero_time(),
            end_time: zero_time(),
            errors: 0,
            measure_duration_millis: 0,
            bytes: 0.0,
            objects: 0.0,
            ops: 0,
            op_type: String::new(),
            segmented: None,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Segmented {
    segment_duration_millis: i64,
    #[serde(default, deserialize_with = "nullable")]
    segments: Vec<Segment>,
    #[serde(default)]
    sorted_by: String,
    #[serde(default = "zero_time")]
    fastest_start: Time,
    #[serde(default = "zero_time")]
    median_start: Time,
    #[serde(default = "zero_time")]
    slowest_start: Time,
    #[serde(default)]
    fastest_bps: f64,
    #[serde(default)]
    fastest_ops: f64,
    #[serde(rename = "MedianBPS", default)]
    median_bps: f64,
    #[serde(rename = "MedianOPS", default)]
    median_ops: f64,
    #[serde(rename = "SlowestBPS", default)]
    slowest_bps: f64,
    #[serde(rename = "SlowestOPS", default)]
    slowest_ops: f64,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
struct Segment {
    start: Time,
    bytes_per_sec: f64,
    obj_per_sec: f64,
    #[serde(default, skip_serializing_if = "is_zero")]
    errors: u64,
}

fn is_zero(number: &u64) -> bool {
    *number == 0
}

impl Group {
    fn merge(&mut self, other: Self) -> Result<()> {
        let had_requests = self.total_requests > 0;
        for (sum, n) in [
            (&mut self.total_requests, other.total_requests),
            (&mut self.total_objects, other.total_objects),
            (&mut self.total_errors, other.total_errors),
            (&mut self.total_bytes, other.total_bytes),
            (&mut self.concurrency, other.concurrency),
        ] {
            add_count(sum, n)?;
        }
        ensure!(
            self.total_errors <= self.total_requests,
            "Warp errors exceed requests"
        );
        if other.total_requests > 0 {
            self.start_time = if had_requests {
                self.start_time.min(other.start_time)
            } else {
                other.start_time
            };
            self.end_time = self.end_time.max(other.end_time);
        }
        if self.title.is_empty() {
            self.title = other.title;
        }
        self.first_errors.extend(
            other
                .first_errors
                .into_iter()
                .take(10usize.saturating_sub(self.first_errors.len())),
        );
        self.hosts.extend(other.hosts);
        self.clients.extend(other.clients);
        for (client, mut segments) in other.requests_by_client {
            self.requests_by_client
                .entry(client)
                .or_default()
                .append(&mut segments);
        }
        self.throughput.merge(other.throughput)?;
        for (ours, theirs) in [
            (&mut self.throughput_by_client, other.throughput_by_client),
            (&mut self.throughput_by_host, other.throughput_by_host),
        ] {
            for (key, throughput) in theirs {
                ours.entry(key).or_default().merge(throughput)?;
            }
        }
        Ok(())
    }
}

impl Throughput {
    fn merge(&mut self, mut other: Self) -> Result<()> {
        if other.ops == 0 {
            return Ok(());
        }
        if self.ops == 0 {
            if let Some(segments) = &mut other.segmented {
                segments.recalculate()?;
            }
            *self = other;
            return Ok(());
        }
        self.start_time = self.start_time.min(other.start_time);
        self.end_time = self.end_time.max(other.end_time);
        self.measure_duration_millis = (self.end_time - self.start_time).num_milliseconds();
        add_count(&mut self.ops, other.ops)?;
        add_count(&mut self.errors, other.errors)?;
        add_rate(&mut self.bytes, other.bytes)?;
        add_rate(&mut self.objects, other.objects)?;
        self.segmented = match (self.segmented.take(), other.segmented) {
            (Some(mut current), Some(other))
                if !current.segments.is_empty() && !other.segments.is_empty() =>
            {
                current.merge(other)?;
                Some(current)
            }
            _ => None,
        };
        Ok(())
    }
}

impl Segmented {
    fn merge(&mut self, other: Self) -> Result<()> {
        ensure!(
            self.segment_duration_millis == other.segment_duration_millis,
            "Warp throughput bucket widths differ; merge the raw traces for a shared time grid"
        );
        let mut by_time: BTreeMap<_, _> = self.segments.drain(..).map(|s| (s.start, s)).collect();
        for segment in other.segments {
            if let Some(existing) = by_time.get_mut(&segment.start) {
                add_rate(&mut existing.bytes_per_sec, segment.bytes_per_sec)?;
                add_rate(&mut existing.obj_per_sec, segment.obj_per_sec)?;
                add_count(&mut existing.errors, segment.errors)?;
            } else {
                by_time.insert(segment.start, segment);
            }
        }
        self.segments = by_time.into_values().collect();
        self.recalculate()
    }

    fn recalculate(&mut self) -> Result<()> {
        if self.segments.is_empty() {
            return Ok(());
        }
        let width_ns = self
            .segment_duration_millis
            .checked_mul(1_000_000)
            .filter(|width| *width > 0)
            .context("invalid Warp segment duration")?;
        self.segments.sort_by_key(|s| s.start);
        let first = self.segments[0].start;
        for pair in self.segments.windows(2) {
            let time = (pair[1].start - first).num_nanoseconds();
            ensure!(
                pair[0].start < pair[1].start && time.is_some_and(|ns| ns % width_ns == 0),
                "Warp throughput buckets are not aligned; merge the raw traces for a shared time grid"
            );
        }
        let by_bytes = self.segments.iter().any(|s| s.bytes_per_sec > 0.0);
        let mut ranked: Vec<_> = self.segments.iter().collect();
        ranked.sort_by(|a, b| {
            if by_bytes {
                a.bytes_per_sec.total_cmp(&b.bytes_per_sec)
            } else {
                a.obj_per_sec.total_cmp(&b.obj_per_sec)
            }
        });
        let (slow, median, fast) = (
            ranked[0],
            ranked[ranked.len().div_ceil(2).min(ranked.len() - 1)],
            ranked[ranked.len() - 1],
        );
        self.sorted_by = if by_bytes { "bps" } else { "ops" }.to_owned();
        (self.slowest_start, self.slowest_bps, self.slowest_ops) =
            (slow.start, slow.bytes_per_sec, slow.obj_per_sec);
        (self.median_start, self.median_bps, self.median_ops) =
            (median.start, median.bytes_per_sec, median.obj_per_sec);
        (self.fastest_start, self.fastest_bps, self.fastest_ops) =
            (fast.start, fast.bytes_per_sec, fast.obj_per_sec);
        Ok(())
    }
}

fn add_count(sum: &mut u64, n: u64) -> Result<()> {
    *sum = sum
        .checked_add(n)
        .context("Warp aggregate counter overflow")?;
    Ok(())
}

fn add_rate(sum: &mut f64, n: f64) -> Result<()> {
    *sum += n;
    ensure!(sum.is_finite(), "Warp aggregate rate overflow");
    Ok(())
}

impl Capture {
    fn read(path: &std::path::Path) -> Result<Self> {
        let capture: Self = serde_json::from_reader(crate::report::warp_input(path)?)
            .with_context(|| path.display().to_string())?;
        ensure!(
            capture.v == 2
                && !capture.by_op_type.is_empty()
                && capture.total.start_time < capture.total.end_time,
            "{} is not a supported Warp v2 capture with an active time range",
            path.display()
        );
        Ok(capture)
    }

    fn merge(&mut self, other: Self) -> Result<()> {
        ensure!(
            self.total.start_time < other.total.end_time
                && other.total.start_time < self.total.end_time,
            "Warp aggregate time ranges do not overlap"
        );
        ensure!(
            self.total.clients.is_disjoint(&other.total.clients),
            "Warp aggregate captures share a client ID"
        );
        self.finished &= other.finished;
        self.total.merge(other.total)?;
        for (ours, theirs) in [
            (&mut self.by_op_type, other.by_op_type),
            (&mut self.by_host, other.by_host),
            (&mut self.by_client, other.by_client),
            (&mut self.by_category, other.by_category),
            (&mut self.by_obj_log_2_size, other.by_obj_log_2_size),
        ] {
            for (key, group) in theirs {
                ours.entry(key).or_default().merge(group)?;
            }
        }
        Ok(())
    }
}

pub fn merge(paths: &[PathBuf], mut output: impl Write) -> Result<()> {
    let (first, rest) = paths.split_first().context("missing aggregate inputs")?;
    let mut capture = Capture::read(first)?;
    for path in rest {
        capture
            .merge(Capture::read(path)?)
            .with_context(|| path.display().to_string())?;
    }
    capture.commandline = "s3anvil merge-warp".into();
    let encoded = serde_json::to_string(&capture)?;
    ensure!(
        !crate::diagnostic::sensitive(&encoded),
        "sensitive data in Warp aggregate, remove credentials before merging"
    );
    output.write_all(encoded.as_bytes())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn imported_errors_remove_signed_urls() -> Result<()> {
        let group: Group = serde_json::from_value(
            json!({"first_errors":["AccessDenied","https://host/file?X-Amz-Signature=hidden"]}),
        )?;
        assert_eq!(group.first_errors[0], "AccessDenied");
        assert!(!serde_json::to_string(&group)?.contains("hidden"));
        Ok(())
    }

    fn sample(start: u32) -> Result<Throughput> {
        let end = format!("2026-01-01T00:00:{:02}Z", start + 2);
        let start = format!("2026-01-01T00:00:{start:02}Z");
        Ok(serde_json::from_value(json!({
            "start_time": start, "end_time": end, "ops": 3, "errors": 1,
            "bytes": 8192, "objects": 2, "measure_duration_millis": 2000,
            "segmented": {"segment_duration_millis": 1000, "segments": [
                {"start": start, "bytes_per_sec": 4096, "obj_per_sec": 1},
                {"start": (start.parse::<Time>()? + chrono::Duration::seconds(1)),
                 "bytes_per_sec": 4096, "obj_per_sec": 1, "errors": 1}
            ]}
        }))?)
    }

    #[test]
    fn sums_shared_buckets_and_preserves_partial_overlap() -> Result<()> {
        let mut merged = sample(0)?;
        merged.merge(sample(1)?)?;
        assert_eq!(merged.ops, 6);
        assert_eq!(merged.measure_duration_millis, 3000);
        let segments = merged.segmented.unwrap();
        assert_eq!(segments.segments.len(), 3);
        assert_eq!(segments.segments[0].bytes_per_sec, 4096.0);
        assert_eq!(segments.segments[1].bytes_per_sec, 8192.0);
        assert_eq!(segments.segments[1].errors, 1);
        assert_eq!(segments.segments[2].bytes_per_sec, 4096.0);
        assert_eq!(segments.fastest_start, segments.segments[1].start);
        Ok(())
    }

    #[test]
    fn rejects_grid_mismatch_and_omits_incomplete_series() -> Result<()> {
        let mut shifted = sample(1)?;
        shifted
            .segmented
            .as_mut()
            .unwrap()
            .segments
            .iter_mut()
            .for_each(|segment| {
                segment.start += chrono::Duration::milliseconds(500);
            });
        let mut merged = sample(0)?;
        assert!(
            merged
                .merge(shifted)
                .unwrap_err()
                .to_string()
                .contains("not aligned")
        );
        let mut sample_without_segments = sample(0)?;
        sample_without_segments.segmented = None;
        let mut merged = sample(0)?;
        merged.merge(sample_without_segments)?;
        merged.merge(sample(0)?)?;
        assert!(merged.segmented.is_none());
        assert_eq!(merged.ops, 9);
        Ok(())
    }
}
