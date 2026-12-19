use crate::{CorsMethod, Dataset, endpoints, init_run, normalize_origin, select};
use anyhow::{Context, Result, ensure};
use clap::Args;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use uuid::Uuid;

#[derive(Args)]
pub struct Discover {
    #[arg(long)]
    bucket: String,
    #[arg(long)]
    endpoint: Option<String>,
    #[arg(long)]
    interface: Option<String>,
    #[arg(long, default_value = "us-east-1")]
    region: String,
    #[arg(long)]
    virtual_host: bool,
    #[arg(long)]
    cors_origin: Option<String>,
    #[arg(long, requires = "cors_origin", value_enum)]
    cors_method: Option<CorsMethod>,
    /// List and read public objects without signing requests.
    #[arg(long)]
    anonymous: bool,
    #[command(flatten)]
    select: select::Options,
    #[arg(long, default_value = "")]
    prefix: String,
    #[arg(long, conflicts_with_all=["versions", "flat", "page_size"], help="Import a read-only elbencho text tree without listing the bucket")]
    tree: Option<PathBuf>,
    #[arg(long, default_value_t = 10000, value_parser = clap::value_parser!(u32).range(1..=1000000))]
    limit: u32,
    #[arg(
        long,
        help = "Discover explicit object versions, excluding delete markers"
    )]
    versions: bool,
    #[arg(
        long,
        help = "List only keys immediately below the prefix using a slash delimiter"
    )]
    flat: bool,
    #[arg(long, default_value_t = 1000, value_parser = clap::value_parser!(u16).range(1..=1000))]
    page_size: u16,
    #[arg(long, default_value = ".s3anvil")]
    output: PathBuf,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Object {
    pub key: String,
    pub size: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_id: Option<String>,
}

pub async fn run(args: Discover) -> Result<()> {
    let select_query = args.select.resolve()?;
    ensure!(
        !args.versions || (select_query.is_none() && !crate::is_directory_bucket(&args.bucket)),
        "version discovery requires a general-purpose bucket without Select"
    );
    let (endpoint, peer_endpoints) = endpoints::resolve(args.endpoint, Vec::new(), false).await?;
    let mut dataset = Dataset {
        version: if args.interface.is_some() {
            5
        } else if args.versions {
            3
        } else {
            1
        },
        id: Uuid::new_v4().to_string(),
        bucket: args.bucket,
        additional_buckets: Vec::new(),
        managed_buckets: false,
        worker_prefixes: None,
        key_pattern: None,
        endpoint,
        interface: args.interface,
        peer_endpoints,
        observe_endpoint: None,
        region: args.region,
        virtual_host: args.virtual_host,
        cors_origin: args
            .cors_origin
            .as_deref()
            .map(normalize_origin)
            .transpose()?,
        cors_method: args.cors_method,
        objects: 0,
        seed_objects: None,
        existing_objects: Vec::new(),
        select_query,
        anonymous: args.anonymous,
        size: 0,
        min_size: None,
        random_size: false,
        cosbench_groups: Vec::new(),
        size_weights: None,
        part_size: None,
        min_part_size: None,
        archive_class: None,
        checksum: None,
        sse_s3: false,
        sse_kms_key_id: None,
        sse_c: false,
        customer_key: None,
        seed: 0,
        zero_payload: false,
        write_only: false,
        write_phase: None,
        iceberg: false,
        iceberg_views: false,
        iceberg_data_endpoint: None,
        zip: false,
        batch: None,
    };
    if let Some(name) = &dataset.interface {
        crate::wire::validate_interface(name)?;
    }
    let limit = args.limit as usize;
    if let Some(path) = args.tree {
        use std::io::{BufRead, BufReader};
        let file =
            std::fs::File::open(&path).with_context(|| format!("open tree {}", path.display()))?;
        for (i, line) in BufReader::new(file).lines().enumerate() {
            let line = line?;
            if line.is_empty() {
                continue;
            }
            let entry = parse_record(&line, &args.prefix)
                .with_context(|| format!("tree line {}", i + 1))?;
            if let Some(object) = entry {
                ensure!(
                    dataset.existing_objects.len() < limit,
                    "tree exceeds --limit"
                );
                dataset.size = dataset.size.max(object.size);
                dataset.existing_objects.push(object);
            }
        }
    } else {
        Listing {
            prefix: &args.prefix,
            flat: args.flat,
            limit,
            page_size: args.page_size,
            versions: args.versions,
            versions_per_key: None,
            skip_empty: false,
        }
        .collect(&mut dataset)
        .await?;
    }
    finish(&mut dataset)?;
    let (_run, _lock) = init_run(&args.output, &dataset)?;
    Ok(())
}

pub struct Listing<'a> {
    pub prefix: &'a str,
    pub flat: bool,
    pub limit: usize,
    pub page_size: u16,
    pub versions: bool,
    pub versions_per_key: Option<u32>,
    pub skip_empty: bool,
}

impl Listing<'_> {
    pub async fn collect(&self, dataset: &mut Dataset) -> Result<()> {
        dataset.size = 0;
        let client = dataset.client().await?;
        let mut counts = std::collections::HashMap::new();
        let mut add =
            |key: Option<&str>, size: Option<i64>, version_id: Option<&str>| -> Result<bool> {
                let key = key.context("missing discovered key")?;
                ensure!(
                    !key.is_empty() && key.starts_with(self.prefix),
                    "server returned key outside discovery prefix"
                );
                ensure!(
                    !self.flat || !key[self.prefix.len()..].contains('/'),
                    "server ignored the discovery delimiter"
                );
                let size = usize::try_from(size.context("missing discovered object size")?)
                    .context("invalid discovered object size")?;
                if self.skip_empty && size == 0 {
                    return Ok(false);
                }
                if let Some(max) = self.versions_per_key {
                    let count = counts.entry(key.to_owned()).or_insert(0);
                    if *count >= max {
                        return Ok(false);
                    }
                    *count += 1;
                }
                dataset.size = dataset.size.max(size);
                dataset.existing_objects.push(Object {
                    key: key.to_owned(),
                    size,
                    version_id: version_id.map(str::to_owned),
                });
                Ok(dataset.existing_objects.len() == self.limit)
            };
        if self.versions {
            visit_versions(
                &client,
                &dataset.bucket,
                self.prefix,
                self.page_size,
                self.flat,
                |version| add(version.key(), version.size(), version.version_id()),
            )
            .await?;
        } else {
            let mut pages = client
                .list_objects_v2()
                .bucket(&dataset.bucket)
                .prefix(self.prefix)
                .set_delimiter(self.flat.then(|| "/".to_owned()))
                .max_keys(i32::from(self.page_size))
                .into_paginator()
                .send();
            'pages: while let Some(page) = pages.next().await {
                for object in page.context("discover existing objects")?.contents() {
                    if add(object.key(), object.size(), None)? {
                        break 'pages;
                    }
                }
            }
        }
        Ok(())
    }
}

fn parse_record(line: &str, prefix: &str) -> Result<Option<Object>> {
    let (size, name) = if let Some(path) = line.strip_prefix("d ") {
        (None, path)
    } else {
        let (size, path) = line
            .strip_prefix("f ")
            .and_then(|v| v.split_once(' '))
            .context("expected d PATH or f BYTES PATH")?;
        (
            Some(size.parse::<usize>().context("invalid object size")?),
            path,
        )
    };
    ensure!(
        name.split('/').all(|part| !matches!(part, "" | "." | ".."))
            && !name.chars().any(char::is_control)
            && prefix.len() + name.len() <= 1024,
        "expected a relative object path within 1024 bytes including prefix"
    );
    Ok(size.map(|size| Object {
        size,
        key: format!("{prefix}{name}"),
        version_id: None,
    }))
}

pub fn finish(dataset: &mut Dataset) -> Result<()> {
    ensure!(
        !dataset.existing_objects.is_empty(),
        "prefix contains no objects"
    );
    dataset.objects = dataset.existing_objects.len() as u64;
    dataset.validate()
}

pub async fn visit_versions(
    client: &aws_sdk_s3::Client,
    bucket: &str,
    prefix: &str,
    page_size: u16,
    flat: bool,
    mut visit: impl FnMut(&aws_sdk_s3::types::ObjectVersion) -> Result<bool>,
) -> Result<bool> {
    let mut marker = (None, None);
    loop {
        let page = client
            .list_object_versions()
            .bucket(bucket)
            .prefix(prefix)
            .set_delimiter(flat.then(|| "/".to_owned()))
            .max_keys(i32::from(page_size))
            .set_key_marker(marker.0.clone())
            .set_version_id_marker(marker.1.clone())
            .send()
            .await
            .context("list object versions")?;
        for version in page.versions() {
            if visit(version)? {
                return Ok(true);
            }
        }
        if page.is_truncated() != Some(true) {
            return Ok(false);
        }
        let next = (
            Some(
                page.next_key_marker()
                    .context("missing next version key marker")?
                    .to_owned(),
            ),
            page.next_version_id_marker().map(str::to_owned),
        );
        ensure!(
            next != marker,
            "version listing repeated its pagination markers"
        );
        marker = next;
    }
}
