use super::{Limits, Stage, StageConfig};
use crate::{Dataset, Load, Mix, NewRun, Op, create};
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use std::{collections::HashMap, fs, path::PathBuf};

#[derive(clap::Args)]
pub struct Args {
    file: PathBuf,
    #[arg(long = "var", value_name = "NAME=VALUE")]
    variables: Vec<String>,
    #[arg(long, default_value = ".s3anvil")]
    output: PathBuf,
    #[arg(long, default_value_t = 1)]
    seed: u64,
    #[arg(long)]
    live_keys: Option<u64>,
    #[command(flatten)]
    limits: Limits,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    warp: Warp,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Warp {
    api: String,
    benchmark: String,
    remote: Remote,
    params: Params,
    #[serde(default)]
    advanced: Advanced,
    #[serde(default)]
    io: Io,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Remote {
    host: Vec<String>,
    bucket: Option<String>,
    region: Option<String>,
    tls: bool,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct Advanced {
    rps_limit: Option<u64>,
    host_select: Option<String>,
    #[serde(default)]
    resolve_host: bool,
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
struct Io {
    prefix: Option<String>,
    no_prefix: Option<bool>,
    md5: bool,
    sse_s3_encrypt: bool,
    sse_c_encrypt: bool,
    checksum: Option<String>,
    storage_class: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct Params {
    duration: Option<String>,
    concurrent: usize,
    objects: Option<u64>,
    files: Option<u64>,
    #[serde(default)]
    list_existing: bool,
    #[serde(default)]
    list_flat: bool,
    #[serde(default)]
    obj: Object,
    batch: Option<u16>,
    max_keys: Option<u16>,
    distribution: Option<HashMap<String, f64>>,
    #[serde(default)]
    keep_data: bool,
    #[serde(default)]
    no_clear: bool,
    #[serde(default)]
    post: bool,
    #[serde(default)]
    range: bool,
    range_size: Option<String>,
    autoterm: Option<AutoTerm>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct Object {
    size: Option<String>,
    parts: Option<usize>,
    part_size: Option<String>,
    #[serde(default)]
    rand_size: bool,
    versions: Option<u32>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AutoTerm {
    enabled: bool,
    dur: Option<String>,
    pct: Option<f64>,
}

fn strip_unsupported_defaults(document: &mut serde_json::Value) {
    use serde_json::json;
    let defaults = [
        ("quiet", json!(false)),
        ("no-color", json!(false)),
        ("json", json!(false)),
        ("bench-data", json!(null)),
        ("warp-client", json!(null)),
        ("server-profile", json!(null)),
        ("remote/insecure", json!(false)),
        ("remote/influxdb", json!("")),
        ("params/metadata", json!(false)),
        ("params/obj/name", json!("warp-multipart.bin")),
        ("io/disable-multipart", json!(false)),
        ("io/disable-sha256-payload", json!(false)),
        ("advanced/stress", json!(false)),
        ("advanced/debug", json!(false)),
        ("advanced/disable-http-keepalive", json!(false)),
        ("advanced/http2", json!(false)),
        ("advanced/sndbuf", json!(32768)),
        ("advanced/rcvbuf", json!(32768)),
        ("advanced/serve", json!(null)),
        ("analyze/verbose", json!(false)),
        ("analyze/host", json!("")),
        ("analyze/filter-op", json!("")),
        ("analyze/segment-duration", json!(null)),
        ("analyze/out", json!(null)),
        ("analyze/skip-duration", json!(null)),
        ("analyze/limit", json!(null)),
        ("analyze/offset", json!(null)),
    ];
    for (path, default) in defaults {
        let (parent, field) = path.rsplit_once('/').unwrap_or(("", path));
        let parent = if parent.is_empty() {
            "/warp".to_owned()
        } else {
            format!("/warp/{parent}")
        };
        if let Some(serde_json::Value::Object(map)) = document.pointer_mut(&parent)
            && map.get(field) == Some(&default)
        {
            map.remove(field);
        }
    }
    if let Some(serde_json::Value::Object(warp)) = document.pointer_mut("/warp")
        && warp.get("analyze") == Some(&json!({}))
    {
        warp.remove("analyze");
    }
}

fn expand(mut text: &str, variables: &[String]) -> Result<String> {
    let mut vars = HashMap::new();
    for var in variables {
        let (key, value) = var.split_once('=').context("expected --var NAME=VALUE")?;
        ensure!(
            !key.is_empty()
                && !value.is_empty()
                && value.len() <= 256
                && value
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-:/".contains(&c)),
            "invalid scalar variable"
        );
        ensure!(vars.insert(key, value).is_none(), "duplicate variable");
    }
    let mut out = String::new();
    while let Some((before, rest)) = text.split_once("{{") {
        let (name, after) = rest.split_once("}}").context("unfinished Warp template")?;
        let key = name
            .trim()
            .strip_prefix('.')
            .context("expected a simple Warp variable")?;
        let value = vars.get(key).context("missing Warp variable")?;
        out.push_str(before);
        out.push_str(value);
        ensure!(out.len() <= 1 << 20, "expanded workload exceeds 1 MiB");
        text = after;
    }
    out.push_str(text);
    ensure!(out.len() <= 1 << 20, "expanded workload exceeds 1 MiB");
    Ok(out)
}

fn units(text: &str, suffixes: &[(&str, u64)]) -> Result<u64> {
    let (number, unit) = text.split_at(
        text.find(|c: char| !c.is_ascii_digit())
            .unwrap_or(text.len()),
    );
    let factor = suffixes
        .iter()
        .find(|(name, _)| *name == unit)
        .context("unknown Warp unit")?
        .1;
    number
        .parse::<u64>()?
        .checked_mul(factor)
        .context("Warp quantity overflow")
}

fn seconds(text: &str) -> Result<u64> {
    units(text, &[("s", 1), ("m", 60), ("h", 3600)])
}

fn bytes(text: &str) -> Result<usize> {
    Ok(units(
        text,
        &[
            ("", 1),
            ("B", 1),
            ("KB", 1000),
            ("MB", 1000000),
            ("GB", 1000000000),
            ("KiB", 1024),
            ("MiB", 1 << 20),
            ("GiB", 1 << 30),
        ],
    )?
    .try_into()?)
}

fn mix(weights: HashMap<String, f64>) -> Result<Mix> {
    let mut result = Mix::default();
    for (name, weight) in weights {
        ensure!(
            (0.0..=u16::MAX as f64).contains(&weight) && weight.fract() == 0.,
            "expected whole operation weights"
        );
        let target = match name.as_str() {
            "get" => &mut result.get,
            "put" => &mut result.put,
            "stat" => &mut result.stat,
            "delete" => &mut result.delete,
            _ => bail!("unsupported mix operation"),
        };
        *target = weight as u16;
    }
    ensure!(result.total() > 0, "empty distribution");
    Ok(result)
}

pub async fn run(args: Args) -> Result<()> {
    ensure!(
        fs::metadata(&args.file)?.len() <= 1 << 20,
        "Warp file exceeds 1 MiB"
    );
    let source = expand(&fs::read_to_string(args.file)?, &args.variables)?;
    let Document { warp: w } = serde_saphyr::from_str(&source)
        .ok()
        .and_then(|mut document| {
            strip_unsupported_defaults(&mut document);
            serde_json::from_value(document).ok()
        })
        .context(
            "invalid or unsupported Warp YAML fields, omit credentials and use the credential chain",
        )?;
    ensure!(w.api == "v1", "expected Warp api v1");
    let bucket = w
        .remote
        .bucket
        .unwrap_or_else(|| "warp-benchmark-bucket".to_owned());
    ensure!(
        bucket
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b".-_".contains(&c))
            && !bucket.is_empty(),
        "expected an existing bucket name"
    );
    let mut endpoints = Vec::new();
    for host in w.remote.host {
        let scheme = if w.remote.tls { "https" } else { "http" };
        ensure!(
            !host.contains(['/', '@', '?', '#', '\\']),
            "expected a bare host or host:port"
        );
        let endpoint = format!("{scheme}://{host}");
        Dataset::validate_endpoint(&endpoint)?;
        endpoints.push(endpoint);
    }
    ensure!(!endpoints.is_empty(), "expected remote host list");
    let p = w.params;
    let versions = p.obj.versions.unwrap_or(1);
    ensure!(
        (1..=1000).contains(&versions)
            && (versions == 1 || matches!(w.benchmark.as_str(), "get" | "stat" | "list")),
        "obj.versions must be 1..1000 and above 1 only for get, stat or list"
    );
    ensure!(
        !p.list_flat || p.list_existing,
        "list-flat requires list-existing"
    );
    ensure!(
        !p.list_existing || matches!(w.benchmark.as_str(), "get" | "stat"),
        "list-existing requires read-only get or stat"
    );
    ensure!(
        !p.list_existing || p.range_size.is_none(),
        "range-size requires generated objects"
    );
    let versioned_reads = !p.list_existing && versions > 1 && w.benchmark != "list";
    let ranged = p.range || p.range_size.is_some();
    ensure!(
        !ranged || w.benchmark == "get" && versions == 1,
        "range settings require get without versions"
    );
    let op = match w.benchmark.as_str() {
        "zip" => Op::ZipGet,
        "get" | "stat" if versioned_reads => Op::VersionedMixed,
        "get" if ranged => Op::Range,
        "put" => Op::Put,
        "get" => Op::Get,
        "stat" => Op::Stat,
        "delete" => Op::Delete,
        "list" => Op::ListScan,
        "mixed" => Op::Mixed,
        "versioned" => Op::VersionedMixed,
        "multipart" => Op::Multipart,
        _ => bail!("unsupported Warp benchmark"),
    };
    ensure!(
        (op == Op::Mixed) == args.live_keys.is_some(),
        "--live-keys is required for mixed and unavailable for other benchmarks"
    );
    ensure!(
        (matches!(op, Op::Mixed | Op::VersionedMixed) && !versioned_reads)
            == p.distribution.is_some(),
        "distribution is required only for mixed and versioned"
    );
    ensure!(
        p.batch.is_none() || op == Op::Delete,
        "batch requires delete"
    );
    ensure!(
        p.max_keys.is_none() || op == Op::ListScan,
        "max-keys requires list"
    );
    ensure!(!p.post || op == Op::Put, "post requires put");
    ensure!(
        p.duration.is_some() || op == Op::Delete,
        "set duration for timed workloads"
    );
    let part_size = p.obj.part_size.as_deref().map(bytes).transpose()?;
    let mut weights = None;
    let mut minimum = None;
    let size = if p.list_existing {
        ensure!(
            p.obj.parts.is_none() && part_size.is_none() && !p.obj.rand_size,
            "list-existing requires no parts or random size generation"
        );
        1
    } else if op == Op::Multipart {
        ensure!(
            p.obj
                .parts
                .is_some_and(|count| (1..=10000).contains(&count)),
            "expected 1 to 10000 parts"
        );
        ensure!(
            p.obj.size.is_none(),
            "multipart size comes from parts and part-size"
        );
        part_size
            .context("missing part-size")?
            .checked_mul(p.obj.parts.context("missing parts")?)
            .context("object size overflow")?
    } else {
        ensure!(
            p.obj.parts.is_none() && part_size.is_none(),
            "parts require multipart"
        );
        let spec = p.obj.size.context("missing obj.size")?;
        if spec.contains(':') {
            let ranges = format!("ranges:{spec}").parse::<crate::sizes::Sizes>()?;
            let maximum = ranges.maximum();
            weights = Some(ranges);
            maximum
        } else if let Some((low, high)) = spec.split_once(',') {
            let low = bytes(low)?;
            let high = bytes(high)?;
            ensure!(low > 0 && low <= high, "invalid Warp size interval");
            if p.obj.rand_size {
                minimum = Some(low);
            }
            high
        } else {
            bytes(&spec)?
        }
    };
    ensure!(p.files.is_none() || op == Op::ZipGet, "files requires zip");
    let objects = if p.list_existing {
        let limit = p.objects.filter(|&n| n > 0).unwrap_or(1_000_000);
        ensure!(
            limit <= 1_000_000,
            "list-existing limit exceeds 1000000 objects"
        );
        limit
    } else if op == Op::ZipGet {
        ensure!(p.objects.is_none(), "zip takes files instead of objects");
        p.files.context("missing files")?
    } else if matches!(op, Op::Multipart | Op::Put) {
        ensure!(
            p.objects.is_none(),
            "omit objects for multipart or fresh PUT"
        );
        1
    } else {
        p.objects.context("missing objects")?
    };
    ensure!(
        !p.obj.rand_size || op != Op::Multipart,
        "random size unavailable for shared multipart"
    );
    let byte_range = if let Some(length) = p.range_size.as_deref() {
        let length = bytes(length)?;
        ensure!(
            weights.is_none() && !p.obj.rand_size && size > 2 && length > 0 && length < size,
            "range-size must be positive and smaller than a fixed object"
        );
        Some(format!("0-{}/{length}", size - 2).parse()?)
    } else {
        None
    };
    ensure!(
        !w.io.md5 || w.io.checksum.is_none(),
        "choose md5 or checksum"
    );
    let checksum =
        w.io.checksum
            .or_else(|| w.io.md5.then(|| "md5".to_owned()))
            .map(|name| {
                use clap::ValueEnum;
                let name = if name.eq_ignore_ascii_case("crc64n") {
                    "crc64nvme"
                } else {
                    &name
                };
                crate::integrity::Checksum::from_str(name, true)
                    .map_err(|_| anyhow::anyhow!("unsupported Warp checksum"))
            })
            .transpose()?;
    let archive_class = match w.io.storage_class.as_deref() {
        None | Some("STANDARD") => None,
        Some("GLACIER") => Some(crate::ArchiveClass::Glacier),
        Some("DEEP_ARCHIVE") => Some(crate::ArchiveClass::DeepArchive),
        _ => bail!("unsupported Warp storage class"),
    };
    ensure!(
        archive_class.is_none() || op == Op::Put,
        "archive storage requires put"
    );
    let auto = p.autoterm.filter(|settings| settings.enabled);
    ensure!(
        auto.is_none() || op != Op::Delete,
        "autoterm requires a timed phase"
    );
    ensure!(
        w.io.prefix.as_deref().is_none_or(|s| s.len() <= 1024
            && !s.chars().any(char::is_control)
            && !crate::diagnostic::sensitive(s)),
        "invalid Warp prefix"
    );
    let key_template =
        w.io.prefix
            .as_deref()
            .filter(|s| !p.list_existing && !s.is_empty())
            .map(|prefix| {
                let prefix = prefix.strip_suffix('/').unwrap_or(prefix);
                format!("{prefix}/{{index}}")
            });
    let dataset: NewRun = serde_json::from_value(serde_json::json!({
        "bucket":bucket, "endpoint":endpoints.remove(0), "peer_endpoints":endpoints,
        "key_template":key_template,
        "region":w.remote.region.unwrap_or_else(crate::region), "resolve_endpoints":w.advanced.resolve_host,
        "objects":objects, "concurrency":p.concurrent, "size":weights.is_none().then_some(size), "min_size":minimum, "size_weights":weights, "part_size":part_size, "seed":args.seed,
        "prefix_per_worker":!p.list_existing && w.io.no_prefix == Some(false) && op != Op::ZipGet,
        "random_size":p.obj.rand_size && weights.is_none(), "checksum":checksum, "archive_class":archive_class,
        "sse_s3":w.io.sse_s3_encrypt, "sse_c":w.io.sse_c_encrypt, "virtual_host":false, "output":args.output
    }))?;
    let load = Load {
        size_only: p.list_existing,
        duration_s: p.duration.as_deref().map(seconds).transpose()?,
        byte_range,
        random_range: ranged && byte_range.is_none(),
        autoterm: auto.is_some(),
        autoterm_window_s: auto
            .as_ref()
            .and_then(|a| a.dur.as_deref())
            .map(seconds)
            .transpose()?,
        autoterm_tolerance: auto.and_then(|a| a.pct),
        rate: w.advanced.rps_limit.filter(|&n| n != 0),
        endpoint_select: match w.advanced.host_select.as_deref() {
            Some("roundrobin") => Some(crate::EndpointSelect::RoundRobin),
            None | Some("weighed") => Some(crate::EndpointSelect::Weighed),
            _ => bail!("unsupported host selection"),
        },
        fresh_keys: op == Op::Put,
        post: p.post,
        random_parts: op == Op::Multipart,
        delete_batch_size: (op == Op::Delete).then_some(p.batch.unwrap_or(100)),
        list_page_size: p.max_keys,
        live_keys: args.live_keys,
        mix: if versioned_reads {
            let one = HashMap::from([(w.benchmark.clone(), 1.0)]);
            Some(mix(one)?)
        } else {
            p.distribution.map(mix).transpose()?
        },
        seed_versions: versioned_reads.then_some(versions as u16),
        list_versions: (op == Op::ListScan && versions > 1).then_some(versions as u16),
        key_order: matches!(op, Op::Get | Op::Stat | Op::Range | Op::ZipGet)
            .then_some(crate::KeyOrder::Random),
        ..Default::default()
    };
    if p.list_existing {
        let listing = crate::discover::Listing {
            prefix: w.io.prefix.as_deref().unwrap_or_default(),
            flat: p.list_flat,
            limit: objects as usize,
            page_size: 1000,
            versions: versions > 1,
            versions_per_key: (versions > 1).then_some(versions),
            skip_empty: true,
        };
        let phase = super::Phase {
            op,
            concurrency: p.concurrent,
            load,
            agents: Vec::new(),
        };
        return run_existing(dataset, phase, listing, args.limits).await;
    }
    let mut phases = Vec::new();
    if !matches!(op, Op::Put | Op::ZipGet) {
        phases.push(Stage::Operation(if op == Op::Multipart {
            Op::MultipartPut
        } else {
            Op::Put
        }));
    }
    if op == Op::ListScan {
        let added_versions = 1..versions;
        phases.extend(added_versions.map(|_| Stage::Operation(Op::Put)));
    }
    phases.push(Stage::Configured(Box::new(StageConfig {
        op,
        load: Some(load),
        concurrency: None,
        agents: Vec::new(),
    })));
    create(
        dataset,
        phases,
        Vec::new(),
        !(p.keep_data || p.no_clear),
        None,
        args.limits,
    )
    .await
}

async fn run_existing(
    args: NewRun,
    phase: super::Phase,
    listing: crate::discover::Listing<'_>,
    limits: Limits,
) -> Result<()> {
    let (mut dataset, output) = crate::standard_dataset(args, None).await?;
    crate::engine::validate_concurrency(phase.concurrency)?;
    if !limits.preview {
        listing.collect(&mut dataset).await?;
        if listing.versions {
            dataset.version = 3;
        }
        crate::discover::finish(&mut dataset)?;
    }
    crate::engine::validate_phase(&dataset, phase.op, phase.load, phase.concurrency, 1)?;
    let phases = [vec![phase]];
    limits.check(
        &dataset,
        &phases,
        &[],
        false,
        false,
        limits.preview.then_some(&listing),
    )?;
    if limits.preview {
        return Ok(());
    }
    let (dir, _lock) = crate::init_run(&output, &dataset)?;
    let client = tokio::sync::OnceCell::new();
    let phase = &phases[0][0];
    limits
        .execute(crate::engine::run(
            &client,
            &dir,
            &dataset,
            phase.op,
            phase.concurrency,
            phase.load,
        ))
        .await
}
