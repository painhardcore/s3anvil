use super::{WarpRow, is_warp_aggregate, warp_input};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, FixedOffset};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::Read,
    path::{Path, PathBuf},
};

#[derive(clap::Args)]
pub struct Args {
    #[arg(required = true)]
    traces: Vec<PathBuf>,
    #[arg(long)]
    op: Option<String>,
    #[arg(long)]
    endpoint: Option<String>,
    #[arg(long, help = "Match the Warp client_id field")]
    client: Option<String>,
    #[arg(long, default_value_t = 0)]
    from_us: u64,
    #[arg(long)]
    until_us: Option<u64>,
    #[arg(long, default_value_t = 0)]
    min_bytes: u64,
    #[arg(long)]
    max_bytes: Option<u64>,
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..), conflicts_with = "details")]
    series_ms: Option<u32>,
    #[arg(long)]
    details: bool,
}

#[derive(Deserialize)]
struct Native {
    key_index: u64,
    range_start: Option<u64>,
    delete_batch_size: Option<u16>,
    delete_count: Option<u16>,
    delete_stride: Option<u64>,
    index: u64,
    op: String,
    bytes: u64,
    status: String,
    endpoint: String,
    start_us: u64,
    latency_us: u64,
    dispatch_us: Option<u64>,
    finish_us: Option<u64>,
    ttfb_us: Option<u64>,
    first_object_us: Option<u64>,
}

#[derive(Serialize)]
struct Request {
    index: u64,
    op: String,
    start_ns: u64,
    duration_ns: u64,
    bytes: u64,
    failed: bool,
    dispatch_ns: Option<u64>,
    finish_ns: Option<u64>,
    ttfb_ns: Option<u64>,
    first_object_ns: Option<u64>,
}

#[derive(Default, Serialize)]
struct Totals {
    successful: u64,
    failed: u64,
    bytes: u128,
    latency_sum_ns: u128,
    latency_max_ns: Option<u64>,
}

fn reader(path: &Path) -> Result<csv::Reader<Box<dyn Read>>> {
    ensure!(
        !is_warp_aggregate(path),
        "raw traces required, cannot reconstruct requests from aggregates"
    );
    Ok(csv::ReaderBuilder::new()
        .delimiter(b'\t')
        .comment(Some(b'#'))
        .from_reader(warp_input(path)?))
}

fn nanos(us: u64) -> Result<u64> {
    us.checked_mul(1000).context("trace timestamp overflow")
}

impl Args {
    fn accepts(&self, op: &str, endpoint: &str, bytes: u64) -> bool {
        self.op
            .as_ref()
            .is_none_or(|value| value.eq_ignore_ascii_case(op))
            && self.endpoint.as_ref().is_none_or(|value| value == endpoint)
            && bytes >= self.min_bytes
            && self.max_bytes.is_none_or(|limit| bytes <= limit)
    }

    fn origin(&self) -> Result<Option<DateTime<FixedOffset>>> {
        let mut native = None;
        let mut origin = None;
        for path in &self.traces {
            let mut input = reader(path)?;
            let headers = input.headers()?;
            let relative = headers.iter().any(|name| name == "start_us");
            ensure!(
                native
                    .replace(relative)
                    .is_none_or(|first| first == relative),
                "cannot combine relative native times with absolute Warp times"
            );
            if relative {
                ensure!(
                    self.client.is_none(),
                    "client filter requires Warp client_id"
                );
            } else {
                let col = headers
                    .iter()
                    .position(|name| name == "start")
                    .context("missing trace start")?;
                for row in input.records() {
                    let start = DateTime::parse_from_rfc3339(&row?[col])?;
                    origin =
                        Some(origin.map_or(start, |value: DateTime<FixedOffset>| value.min(start)));
                }
            }
        }
        ensure!(native == Some(true) || origin.is_some(), "no Warp rows");
        Ok(origin)
    }
}

pub fn analyze(args: Args) -> Result<()> {
    ensure!(
        args.until_us.is_none_or(|end| end > args.from_us)
            && args.max_bytes.is_none_or(|max| max >= args.min_bytes),
        "invalid time or size range"
    );
    let origin = args.origin()?;
    let mut output = csv::WriterBuilder::new()
        .has_headers(args.details)
        .from_writer(std::io::stdout().lock());
    let mut bins = BTreeMap::<(u64, String), Totals>::new();
    let mut matched = false;
    let mut accept = |row: Request| -> Result<()> {
        let us = row.start_ns / 1000;
        if us < args.from_us || args.until_us.is_some_and(|end| us >= end) {
            return Ok(());
        }
        ensure!(
            !row.op.is_empty()
                && row.op.len() <= 64
                && row
                    .op
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')),
            "invalid operation label"
        );
        ensure!(
            !crate::diagnostic::sensitive(&row.op),
            "sensitive operation label"
        );
        matched = true;
        if args.details {
            output.serialize(row)?;
        } else {
            let start = args.series_ms.map_or(0, |ms| {
                let width = u64::from(ms) * 1000;
                us / width * width
            });
            let totals = bins.entry((start, row.op)).or_default();
            if row.failed {
                totals.failed += 1;
            } else {
                totals.successful += 1;
                totals.bytes += u128::from(row.bytes);
                totals.latency_sum_ns += u128::from(row.duration_ns);
                totals.latency_max_ns = totals.latency_max_ns.max(Some(row.duration_ns));
            }
        }
        Ok(())
    };
    for path in &args.traces {
        let mut input = reader(path)?;
        if let Some(origin) = origin {
            for (i, row) in input.deserialize::<WarpRow>().enumerate() {
                let row = row?;
                if !args.accepts(&row.op, &row.endpoint, row.bytes)
                    || args.client.as_ref().is_some_and(|v| v != &row.client_id)
                {
                    continue;
                }
                let offset = |time: DateTime<FixedOffset>| -> Result<u64> {
                    Ok(u64::try_from(
                        (time - origin)
                            .num_nanoseconds()
                            .context("trace time overflow")?,
                    )?)
                };
                ensure!(row.end >= row.start, "negative Warp interval");
                let failed = !row.error.is_empty();
                let ttfb_ns = if failed { None } else { row.ttfb()? };
                accept(Request {
                    index: row.idx.unwrap_or(i as u64),
                    op: row.op.to_ascii_uppercase(),
                    start_ns: offset(row.start)?,
                    duration_ns: row.duration_ns,
                    bytes: row.bytes,
                    failed,
                    dispatch_ns: None,
                    finish_ns: Some(offset(row.end)?),
                    ttfb_ns,
                    first_object_ns: None,
                })?;
            }
        } else {
            for row in input.deserialize::<Native>() {
                let row = row?;
                if !args.accepts(&row.op, &row.endpoint, row.bytes) {
                    continue;
                }
                ensure!(
                    matches!(row.status.as_str(), "ok" | "error"),
                    "unknown native trace status"
                );
                ensure!(
                    match (row.dispatch_us, row.finish_us) {
                        (Some(dispatch), Some(end)) =>
                            row.start_us <= dispatch
                                && dispatch <= end
                                && (end - row.start_us).abs_diff(row.latency_us) <= 1,
                        (None, None) => true,
                        _ => false,
                    },
                    "invalid native dispatch or completion"
                );
                accept(Request {
                    index: row.index,
                    op: row.op.to_ascii_uppercase(),
                    start_ns: nanos(row.start_us)?,
                    duration_ns: nanos(row.latency_us)?,
                    bytes: row.bytes,
                    failed: row.status == "error",
                    dispatch_ns: row.dispatch_us.map(nanos).transpose()?,
                    finish_ns: row.finish_us.map(nanos).transpose()?,
                    ttfb_ns: row.ttfb_us.map(nanos).transpose()?,
                    first_object_ns: row.first_object_us.map(nanos).transpose()?,
                })?;
            }
        }
    }
    ensure!(matched, "no matching requests");
    if !args.details {
        output.write_record([
            "start_us",
            "op",
            "successful",
            "failed",
            "bytes",
            "latency_sum_ns",
            "latency_max_ns",
        ])?;
        for ((start, op), totals) in bins {
            output.serialize((start, op, totals))?;
        }
    }
    output.flush()?;
    Ok(())
}

pub fn replay_events(
    paths: &[PathBuf],
    limit: usize,
    max_objects: usize,
    failure_status: Option<u16>,
) -> Result<Vec<crate::replay::Event>> {
    let expected = |failed: bool| {
        failed
            .then(|| failure_status.context("failed replay rows require --failure-status"))
            .transpose()
    };
    use crate::replay::Event;
    let mut keys = std::collections::HashMap::new();
    let mut events = Vec::new();
    let mut native = None;
    for path in paths {
        let mut input = reader(path)?;
        let relative = input.headers()?.iter().any(|name| name == "start_us");
        ensure!(
            native
                .replace(relative)
                .is_none_or(|first| first == relative),
            "cannot combine native and Warp replay clocks"
        );
        let mut map_key = |key: String, unique: bool| -> Result<u64> {
            let next = keys.len() as u64;
            let index = *keys.entry(key).or_insert(next);
            ensure!(!unique || index == next, "duplicate key in batch replay");
            ensure!(keys.len() <= max_objects, "replay exceeds --max-objects");
            Ok(index)
        };
        if relative {
            for row in input.deserialize::<Native>() {
                ensure!(events.len() < limit, "replay exceeds --max-requests");
                let row = row?;
                ensure!(
                    matches!(row.status.as_str(), "ok" | "error"),
                    "invalid replay status"
                );
                let batch = row.delete_batch_size.is_some();
                let index = map_key(row.key_index.to_string(), batch)?;
                let mut event = Event::new(
                    index,
                    i128::from(row.start_us) * 1000,
                    &row.op,
                    row.bytes,
                    row.range_start,
                    expected(row.status == "error")?,
                )?;
                match (row.delete_batch_size, row.delete_count, row.delete_stride) {
                    (None, None, None) => {}
                    (Some(size), Some(count), Some(stride))
                        if row.op.eq_ignore_ascii_case("delete")
                            && (1..=1000).contains(&size)
                            && (1..=size).contains(&count)
                            && stride > 0 =>
                    {
                        for i in 1..u64::from(count) {
                            let key = i
                                .checked_mul(stride)
                                .and_then(|offset| row.key_index.checked_add(offset))
                                .context("batch key overflow")?;
                            map_key(key.to_string(), true)?;
                        }
                        event.delete_count = Some(count);
                    }
                    _ => anyhow::bail!("batch replay needs valid delete count and stride"),
                }
                events.push(event);
            }
        } else {
            for row in input.deserialize::<WarpRow>() {
                let row = row?;
                ensure!(row.n_objects == 1, "replay requires single-key requests");
                let key = row
                    .file
                    .filter(|key| !key.is_empty())
                    .context("Warp replay needs the file column")?;
                let start = row
                    .start
                    .timestamp_nanos_opt()
                    .context("Warp timestamp outside nanosecond range")?;
                ensure!(events.len() < limit, "replay exceeds --max-requests");
                events.push(Event::new(
                    map_key(key, false)?,
                    i128::from(start),
                    &row.op,
                    row.bytes,
                    None,
                    expected(!row.error.is_empty())?,
                )?);
            }
        }
    }
    ensure!(!events.is_empty(), "empty replay");
    let batched = events[0].delete_count.is_some();
    ensure!(
        events
            .iter()
            .all(|event| event.delete_count.is_some() == batched),
        "supply batch deletes as a separate phase"
    );
    events.sort_by_key(|event| event.start);
    if native == Some(false) {
        let origin = events[0].start;
        for event in &mut events {
            event.start -= origin;
        }
    }
    Ok(events)
}
