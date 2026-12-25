mod arrival;
mod audit;
mod autoterm;
mod batch;
mod checks;
mod cluster;
mod conformance;
mod cosbench;
mod cosbench_control;
mod diagnostic;
mod discover;
mod endpoints;
mod engine;
mod fault;
mod gate;
mod iceberg;
mod influx;
mod integrity;
mod keys;
mod live;
mod metrics;
mod netbench;
mod payload;
mod profile;
mod range;
mod replay;
mod report;
mod response;
mod retry;
mod scenario;
mod scope;
mod select;
mod sequence;
mod serve;
mod shared_upload;
mod sizes;
mod snapshot;
mod sweep;
mod tenants;
mod versioned;
mod warp_aggregate;
mod warp_merge;
mod wire;
mod ycsb;
mod zip_workload;

use anyhow::{Context, Result, bail, ensure};
use aws_config::{BehaviorVersion, retry::RetryConfig};
use aws_sdk_s3::{Client, config::Region};
use clap::{Args, Parser, Subcommand, ValueEnum};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::LazyLock,
};
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::watch,
};
use uuid::Uuid;

const MAX_OBJECT_SIZE: usize = 64 * 1024 * 1024;
const MAX_MULTIPART_PARTS: usize = 10_000;

static STOP: LazyLock<watch::Sender<bool>> = LazyLock::new(|| watch::Sender::new(false));

#[derive(Parser)]
#[command(version, about = "Benchmark S3 storage and verify the data it returns")]
struct Cli {
    #[arg(
        long,
        help = "Expose live /metrics at HOST:PORT for local bench or test"
    )]
    prometheus_listen: Option<std::net::SocketAddr>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    #[command(about = "Run concurrent S3 workloads using separate AWS profiles and quotas")]
    Tenants(tenants::Args),
    #[command(about = "Discover S3 API support and configuration without changing the source")]
    Capabilities(audit::Capabilities),
    #[command(about = "Check a seeded object history against an in-memory model")]
    Model(audit::Model),
    #[command(
        about = "Run identical seeded histories against two S3 targets and report discrepancies"
    )]
    Differential(audit::Differential),
    #[command(
        about = "Apply correctness budgets to saved phase results and optionally produce JUnit XML"
    )]
    Gate(gate::Args),
    #[command(about = "Measure a rate or concurrency series and retest its latency boundary")]
    Sweep(Box<sweep::Args>),
    /// Check raw TCP transfer rates between two hosts without S3.
    Netbench(netbench::Args),
    #[command(about = "Run a Warp v1 YAML workload in an isolated run prefix")]
    RunWarp(scenario::warp::Args),
    #[command(about = "Run an S3 workflow expressed in COSBench XML")]
    RunCosbench(cosbench::Args),
    #[command(about = "Accept S3 workload submissions from the COSBench CLI")]
    ServeCosbench(cosbench_control::Args),
    /// Record an existing S3 corpus for read-only benchmarking
    Discover(discover::Discover),
    /// Write or exercise an isolated dataset in an existing bucket
    Bench {
        #[command(subcommand)]
        operation: Work,
    },
    /// Read and verify every object in a dataset
    Test(Existing),
    /// Prepare and benchmark an Apache Iceberg REST catalog
    Iceberg {
        #[command(subcommand)]
        command: iceberg::Command,
    },
    /// Check conditional writes, metadata, batch deletes and version visibility
    Suite {
        run: PathBuf,
        /// Include ranges, conditional reads and copies, tag removal and legal holds.
        #[arg(long)]
        extended: bool,
    },
    /// Recover space occupied by a run, including old versions
    Clean {
        run: PathBuf,
        /// Allow deletion of versions protected by governance retention.
        #[arg(long)]
        bypass_governance: bool,
    },
    /// Execute a versioned JSON workload
    Run {
        scenario: PathBuf,
        /// Supply a JSON value to a {"$var":"NAME"} reference in the scenario.
        #[arg(long = "var", value_name = "NAME=JSON")]
        variables: Vec<String>,
        #[command(flatten)]
        limits: scenario::Limits,
    },
    /// Run one phase on agents over SSH or on local child processes
    Distributed {
        op: Op,
        #[command(flatten)]
        workload: Existing,
        #[arg(long = "agent", required = true)]
        agents: Vec<String>,
    },
    /// Serve one benchmark phase over standard input/output
    Agent,
    /// Print an offline result summary
    Analyze { result: PathBuf },
    #[command(
        about = "Filter native or Warp raw requests and write CSV totals, intervals or details"
    )]
    AnalyzeTrace(report::trace::Args),
    #[command(about = "Replay raw operations in a new disposable namespace")]
    Replay(replay::Args),
    #[command(about = "Upload disjoint parts of one new object from multiple agents and verify it")]
    SharedUpload(shared_upload::Args),
    #[command(
        about = "Race seeded PUT, GET and HEAD requests over shared keys and check every endpoint"
    )]
    AtomicPool(checks::pool::Args),
    #[command(hide = true)]
    UploadAgent,
    /// Serve saved benchmark phase reports over HTTP
    Serve {
        run: PathBuf,
        #[arg(long, default_value = "127.0.0.1:7762")]
        listen: std::net::SocketAddr,
    },
    /// Capture a timed profile from a MinIO-compatible admin endpoint
    Profile(profile::ArgsProfile),
    /// Export a saved report in InfluxDB line protocol
    ExportInflux {
        result: PathBuf,
        #[arg(long, requires_all = ["org", "bucket"])]
        endpoint: Option<String>,
        #[arg(long, requires = "endpoint")]
        org: Option<String>,
        #[arg(long, requires = "endpoint")]
        bucket: Option<String>,
    },
    /// Combine repeated measurements of the same workload
    Merge {
        #[arg(required = true, num_args = 2..)]
        results: Vec<PathBuf>,
    },
    #[command(about = "Compare benchmark throughput and latency")]
    Compare {
        baseline: PathBuf,
        candidate: PathBuf,
        #[command(flatten)]
        limits: report::CompareLimits,
    },
    /// Summarize Warp --full TSV or .csv.zst output
    ImportWarp { trace: PathBuf },
    /// Combine raw Warp traces or v2 aggregate captures.
    MergeWarp {
        #[arg(long)]
        output: PathBuf,
        #[arg(required = true, num_args = 2..)]
        traces: Vec<PathBuf>,
    },
}

#[derive(Subcommand)]
enum Work {
    /// Create a run and upload its objects. Start here.
    Put(Box<NewRun>),
    /// Download objects and verify every byte
    Get(Existing),
    /// Read object metadata with HEAD
    Stat(Existing),
    /// Look up single keys with ListObjectsV2
    List(Existing),
    /// Verify a paginated listing of the complete seeded dataset
    ListScan(Existing),
    /// Copy objects on the server
    Copy(Existing),
    /// Delete the run's objects, one by one or in batches
    Delete(Existing),
    /// Run a weighted mix of GET, PUT, HEAD, LIST, range and DELETE
    Mixed(Existing),
    /// Download byte ranges and verify them
    Range(Existing),
    #[command(about = "Run a saved S3 Select query against discovered objects")]
    Select(Existing),
    /// Validate CORS preflight responses
    Options(Existing),
    /// Upload a ZIP archive of the seeded dataset to each bucket
    ZipPrepare(Box<NewRun>),
    /// Read and verify members served by MinIO-compatible ZIP extraction
    ZipGet(Existing),
    /// Upload tar batches for MinIO-compatible server-side extraction
    Snowball(Box<NewRun>),
    /// Upload one body per batch and write it to several keys on the server
    Fanout(Box<NewRun>),
    /// Read and verify every member of each batch
    BatchGet(Existing),
    /// Request restoration of archived objects
    Restore(Existing),
    /// Create a run and upload its objects in parts
    MultipartPut(Box<NewRun>),
    /// Read individual parts from a multipart dataset.
    Multipart(Existing),
    /// Set governance retention on a dataset in an Object Lock bucket.
    Retention(Existing),
    /// Overwrite keys and check that every read sees a complete version
    Atomic(Existing),
    /// Set and read back object tags
    Tagging(Existing),
    /// Fetch and validate object access control lists
    AclGet(Existing),
    /// Set a canned access control list on each object
    AclPut(Existing),
    /// Read and validate bucket ACLs
    BucketAclGet(Existing),
    /// Write and verify tags on the run's disposable buckets
    BucketTagging(Existing),
    /// Check DeleteObjects on disposable keys
    MultiDelete(Existing),
    /// Append to objects in an S3 Express directory bucket
    Append(Existing),
    /// Check metadata replacement through server-side copy
    Metadata(Existing),
    /// Check version creation, reads and deletion on a versioned bucket
    Versioned(Existing),
    /// Run weighted GET, HEAD, PUT, and DELETE against explicit object versions.
    VersionedMixed(Existing),
    /// Check conditional writes with If-Match and If-None-Match
    Conditional(Existing),
}

#[derive(Clone, Copy, ValueEnum, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
enum EndpointSelect {
    RoundRobin,
    LeastInFlight,
    Weighed,
}

#[derive(Clone, Copy, ValueEnum, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
enum KeyOrder {
    Sequential,
    Random,
    Shuffled,
    Zipfian,
    Hotspot,
    Latest,
    Exponential,
}

#[derive(Clone, Copy, ValueEnum, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
enum ArchiveClass {
    Glacier,
    DeepArchive,
}

impl From<ArchiveClass> for aws_sdk_s3::types::StorageClass {
    fn from(class: ArchiveClass) -> Self {
        match class {
            ArchiveClass::Glacier => Self::Glacier,
            ArchiveClass::DeepArchive => Self::DeepArchive,
        }
    }
}

#[derive(Clone, Copy, ValueEnum, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
enum RestoreTier {
    Bulk,
    Standard,
    Expedited,
}

#[derive(Clone, Copy, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
enum CorsMethod {
    Get,
    Head,
    Put,
    Post,
    Delete,
}

impl CorsMethod {
    fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Head => "HEAD",
            Self::Put => "PUT",
            Self::Post => "POST",
            Self::Delete => "DELETE",
        }
    }
}

#[derive(Clone, Copy, ValueEnum, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
enum ObjectAcl {
    Private,
    BucketOwnerRead,
    BucketOwnerFullControl,
}

impl From<ObjectAcl> for aws_sdk_s3::types::ObjectCannedAcl {
    fn from(acl: ObjectAcl) -> Self {
        match acl {
            ObjectAcl::Private => Self::Private,
            ObjectAcl::BucketOwnerRead => Self::BucketOwnerRead,
            ObjectAcl::BucketOwnerFullControl => Self::BucketOwnerFullControl,
        }
    }
}

impl From<RestoreTier> for aws_sdk_s3::types::Tier {
    fn from(tier: RestoreTier) -> Self {
        match tier {
            RestoreTier::Bulk => Self::Bulk,
            RestoreTier::Standard => Self::Standard,
            RestoreTier::Expedited => Self::Expedited,
        }
    }
}

#[derive(Clone, Copy, Args, Default, Deserialize, Serialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
struct Load {
    #[arg(skip)]
    #[serde(skip_serializing_if = "Option::is_none")]
    cosbench_group: Option<usize>,
    #[arg(long, help = "Use legacy Signature V2 on path-style custom endpoints")]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    signature_v2: bool,
    #[arg(
        long,
        help = "Sign custom headers and query parameters from S3ANVIL_SIGNED_OPTIONS"
    )]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    signed_options: bool,
    #[arg(long, help = "Use the SDK transport for GET, range, stat or PUT")]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    sdk: bool,
    #[arg(
        long,
        help = "Split each GET into concurrent verified byte ranges, 2..64"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    range_concurrency: Option<u16>,
    #[arg(
        long,
        help = "Limit global logical payload bytes per second across all agents"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    bandwidth: Option<u64>,
    #[arg(long, help = "Limit logical payload bytes per second per agent")]
    #[serde(skip_serializing_if = "Option::is_none")]
    agent_bandwidth: Option<u64>,
    #[arg(long, help = "Limit logical payload bytes per second per worker")]
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_bandwidth: Option<u64>,
    /// Scheduled arrivals per second. Omit for closed-loop load.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..=1_000_000_000))]
    rate: Option<u64>,
    #[arg(long, help = "Ramp linearly from --rate to this rate over --duration")]
    #[serde(skip_serializing_if = "Option::is_none")]
    end_rate: Option<u64>,
    #[arg(
        long,
        help = "Schedule each group of this many requests at its first arrival"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    burst_size: Option<u64>,
    #[arg(
        long,
        requires = "rate",
        help = "Use seeded exponential inter-arrival times at the requested mean rate"
    )]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    poisson: bool,
    /// Total logical operations. Keys cycle through the dataset.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    requests: Option<u64>,
    /// Stop starting operations after this many seconds. In-flight operations finish.
    #[arg(long = "duration", conflicts_with = "requests", value_parser = clap::value_parser!(u64).range(1..=86400))]
    duration_s: Option<u64>,
    #[arg(
        long,
        help = "Start the measured phase at an RFC 3339 timestamp after preparation"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    start_at: Option<chrono::DateTime<chrono::Utc>>,
    #[arg(
        long = "pause",
        conflicts_with = "start_at",
        value_parser = clap::value_parser!(u64).range(1..=86400),
        help = "Wait this many seconds after preparation before the measured phase"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    pause_s: Option<u64>,
    #[arg(
        long,
        help = "Fail when reported agent start times span more than this many milliseconds"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    max_start_skew_ms: Option<u32>,
    /// Upload each request to a fresh key in a PUT or multipart PUT phase.
    #[arg(long)]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    fresh_keys: bool,
    /// Upload using a signed S3 POST form.
    #[arg(long)]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    post: bool,
    /// Fail a logical operation if it runs longer than this many milliseconds.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..=86400000))]
    request_timeout_ms: Option<u64>,
    #[arg(
        long,
        help = "Inject a client-side read fault starting at request index zero"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    fault: Option<fault::Fault>,
    #[arg(
        long,
        requires = "fault",
        help = "Select every Nth logical request globally, default 1"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    fault_every: Option<u64>,
    #[arg(
        long,
        requires = "fault",
        help = "Fail this many initial attempts per selected request, default 1"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    fault_attempts: Option<u8>,
    #[arg(
        long,
        help = "Measure time to the first response body byte for GET, range and multipart reads"
    )]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    ttfb: bool,
    #[arg(
        long,
        help = "Measure time to the first decoded object on list or list-scan"
    )]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    first_object: bool,
    #[arg(long = "read-retries", value_parser = clap::value_parser!(u8).range(1..=16), help = "Retry a transient GET, range, or stat failure up to this many times")]
    #[serde(skip_serializing_if = "Option::is_none")]
    read_retries: Option<u8>,
    #[arg(long, requires = "read_retries", value_parser = clap::value_parser!(u64).range(1..=60_000), help = "Initial read retry delay in milliseconds. Defaults to 20")]
    #[serde(skip_serializing_if = "Option::is_none")]
    retry_delay_ms: Option<u64>,
    /// Stop early after sustained, steady throughput.
    #[arg(long, conflicts_with = "requests")]
    autoterm: bool,
    /// Number of one-second samples used to check stability. Defaults to 15.
    #[arg(long = "autoterm-window", requires = "autoterm", value_parser = clap::value_parser!(u64).range(2..=86400))]
    autoterm_window_s: Option<u64>,
    /// Allowed percentage deviation from the window mean. Defaults to 7.5.
    #[arg(long, requires = "autoterm")]
    autoterm_tolerance: Option<f64>,
    /// Maximum in-flight parts per multipart upload. Defaults to one.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..=8))]
    part_concurrency: Option<u64>,
    #[arg(
        long,
        help = "Sample multipart part numbers uniformly with replacement"
    )]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    random_parts: bool,
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..), help = "Issue this many reads per key on a sequential or shuffled pass")]
    #[serde(skip_serializing_if = "Option::is_none")]
    repeat: Option<u32>,
    #[arg(
        long,
        help = "Let the next free worker claim each read in a finite, unpaced phase"
    )]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    dynamic: bool,
    /// Keys requested per page by list-scan. Defaults to 1,000.
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..=1000))]
    list_page_size: Option<u16>,
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..=1000), help = "Scan object versions with list-scan and expect this many data versions per run key")]
    #[serde(skip_serializing_if = "Option::is_none")]
    list_versions: Option<u16>,
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..=1000), help = "Write this many versions of each key before versioned-mixed")]
    #[serde(skip_serializing_if = "Option::is_none")]
    seed_versions: Option<u16>,
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..=1000), help = "Time DeleteObjects requests over disjoint batches of run keys")]
    #[serde(skip_serializing_if = "Option::is_none")]
    delete_batch_size: Option<u16>,
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..=1000), help = "Set and verify governance retention on this many newest data versions per run key")]
    #[serde(skip_serializing_if = "Option::is_none")]
    retention_versions: Option<u16>,
    /// Days to keep the restored copy available. Defaults to one.
    #[arg(long, value_parser = clap::value_parser!(i32).range(1..))]
    restore_days: Option<i32>,
    /// Retrieval tier for restore. Defaults to standard.
    #[arg(long, value_enum)]
    restore_tier: Option<RestoreTier>,
    /// Poll for restore completion for up to this many seconds.
    #[arg(long = "restore-wait", value_parser = clap::value_parser!(u64).range(1..=86400))]
    restore_wait_s: Option<u64>,
    /// Canned ACL for acl-put. Defaults to bucket-owner-full-control.
    #[arg(long, value_enum)]
    acl: Option<ObjectAcl>,
    /// Request routing across the configured endpoints. Defaults to round-robin.
    #[arg(long, value_enum)]
    endpoint_select: Option<EndpointSelect>,
    #[arg(
        long,
        value_enum,
        help = "Select the seeded access distribution within each shard"
    )]
    key_order: Option<KeyOrder>,
    /// Verify downloaded length only, for load comparisons.
    #[arg(long)]
    size_only: bool,
    /// Verify discovered objects using s3tester legacy key blocks (verify mode 3).
    #[arg(long, conflicts_with = "size_only")]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    s3tester_legacy: bool,
    /// Read FIRST-LAST, or choose a seeded SIZE-byte slice within FIRST-LAST/SIZE.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    byte_range: Option<range::ReadRange>,
    #[arg(
        long,
        conflicts_with = "byte_range",
        help = "Choose a seeded random range length and offset per request"
    )]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    random_range: bool,
    /// Capture each worker's requests in a compressed TSV file.
    #[arg(long)]
    trace: bool,
    /// Send interval counters to InfluxDB during the phase.
    #[arg(long)]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    influx: bool,
    /// Number of generated Parquet rows per Iceberg snapshot append. Defaults to 1,024.
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..=65536))]
    rows_per_file: Option<u32>,
    /// Number of Parquet files committed in one Iceberg snapshot. Defaults to one.
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..=16))]
    files_per_commit: Option<u16>,
    /// Retry definitive Iceberg snapshot conflicts. Defaults to three retries.
    #[arg(long, value_parser = clap::value_parser!(u8).range(0..=10))]
    commit_retries: Option<u8>,
    /// Fail planning if the catalog yields no file scan tasks.
    #[arg(long)]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    require_scan_files: bool,
    #[arg(
        long,
        help = "Operation weights, such as get=9,put=1. Delete requires --live-keys or versioned-mixed"
    )]
    mix: Option<Mix>,
    #[arg(
        long,
        conflicts_with = "mix",
        help = "Cycle mixed operations in logical request order, e.g. get,stat,get,put"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    sequence: Option<sequence::Sequence>,
    #[arg(
        long,
        value_enum,
        help = "Use an S3 record workload from the YCSB A–F presets"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    ycsb: Option<ycsb::Profile>,
    #[arg(
        long,
        help = "Maximum live objects across all agents in an isolated mixed workload"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    live_keys: Option<u64>,
    #[arg(
        long,
        help = "Race two overwrites with GET and HEAD in each atomic probe"
    )]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    atomic_overlap: bool,
    #[arg(long, requires = "atomic_overlap", value_parser = clap::value_parser!(u32).range(1..), help = "Repeat overwrite races on the same probe key")]
    #[serde(skip_serializing_if = "Option::is_none")]
    atomic_rounds: Option<u32>,
    /// Sample mixed read or copy source keys from FIRST-LAST, optionally within @FIRST-LAST buckets.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    read_scope: Option<scope::Scope>,
    /// Sample mixed write keys from FIRST-LAST, optionally within @FIRST-LAST bucket indices.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    write_scope: Option<scope::Scope>,
    #[arg(long, help = "Place copied objects in this zero-based dataset bucket")]
    #[serde(skip_serializing_if = "Option::is_none")]
    copy_to_bucket: Option<u16>,
}

impl Load {
    fn shard_requests(self, total: u64, shard: u64, shards: u64) -> u64 {
        let repeat = u64::from(self.repeat.unwrap_or(1));
        ((total / repeat - 1 - shard) / shards + 1) * repeat
    }

    fn default_requests(self, op: Op, objects: u64, buckets: usize) -> u64 {
        if let Some(size) = self.delete_batch_size {
            let stride = buckets as u64;
            let block = stride * u64::from(size);
            return objects / block * stride + (objects % block).min(stride);
        }
        if op == Op::ListScan { 1 } else { objects }
    }

    fn first_metric(self) -> Option<&'static str> {
        if self.ttfb {
            Some("ttfb")
        } else {
            self.first_object.then_some("first_object")
        }
    }

    fn selection(self) -> KeyOrder {
        self.key_order
            .or_else(|| self.ycsb.map(ycsb::Profile::order))
            .unwrap_or(if self.live_keys.is_some() {
                KeyOrder::Random
            } else {
                KeyOrder::Sequential
            })
    }

    fn mixed_weights(self) -> Mix {
        self.mix
            .or_else(|| self.sequence.map(sequence::Sequence::weights))
            .or_else(|| self.ycsb.map(ycsb::Profile::mix))
            .unwrap_or(Mix {
                get: 9,
                put: 1,
                ..Default::default()
            })
    }

    fn scoped_keys(
        self,
        op: Op,
        dataset: &Dataset,
        partition: (u64, u64),
    ) -> Result<Option<[Option<scope::Keys>; 2]>> {
        if self.read_scope.is_none() && self.write_scope.is_none() {
            return Ok(None);
        }
        ensure!(
            op == Op::Mixed || (op == Op::Copy && self.write_scope.is_none()),
            "read scopes require mixed or copy, and write scopes require mixed"
        );
        Ok(Some([
            self.read_scope
                .map(|scope| scope.keys(dataset, partition))
                .transpose()?,
            self.write_scope
                .map(|scope| scope.keys(dataset, partition))
                .transpose()?,
        ]))
    }

    fn validate_range(self, op: Op, dataset: &Dataset) -> Result<()> {
        if self.random_range {
            ensure!(
                self.byte_range.is_none()
                    && dataset.minimum_size() > 0
                    && (op == Op::Range || op == Op::Mixed && self.mixed_weights().range > 0),
                "random range requires nonempty ranged reads without a byte range"
            );
        }
        if let Some(range) = self.byte_range {
            ensure!(
                op == Op::Range || (op == Op::Mixed && self.mixed_weights().range > 0),
                "byte range requires range or a mixed workload with ranged reads"
            );
            range.validate(dataset.minimum_size())?;
        }
        Ok(())
    }

    fn validate_keys(self, op: Op, dataset: &Dataset, shards: u64) -> Result<()> {
        ensure!(
            self.max_start_skew_ms.is_none() || shards > 1,
            "start skew requires multiple agents"
        );
        if let Some(profile) = self.ycsb {
            profile.validate(op, dataset, self)?;
        }
        ensure!(
            self.sequence.is_none() || op == Op::Mixed && self.mix.is_none(),
            "sequence requires mixed without --mix"
        );
        if self.dynamic || self.repeat.is_some() {
            ensure!(
                matches!(op, Op::Get | Op::Stat | Op::Range | Op::ZipGet)
                    && self.duration().is_none(),
                "dynamic scheduling and repeats require finite get, stat, range or zip-get"
            );
            ensure!(
                !self.dynamic || self.rate.is_none(),
                "dynamic scheduling requires unpaced reads"
            );
            ensure!(
                self.repeat.is_none()
                    || self.requests.is_none()
                        && matches!(
                            self.key_order,
                            None | Some(KeyOrder::Sequential | KeyOrder::Shuffled)
                        ),
                "repeat requires one sequential or shuffled pass without --requests"
            );
        }
        ensure!(
            self.atomic_rounds
                .is_none_or(|n| n > 0 && self.atomic_overlap),
            "atomic rounds require atomic overlap and a positive count"
        );
        ensure!(
            !self.atomic_overlap || (op == Op::Atomic && dataset.minimum_size() > 0),
            "atomic overlap requires atomic with nonempty objects"
        );
        ensure!(
            self.retention_versions.is_none_or(|n| op == Op::Retention
                && (1..=1000).contains(&n)
                && !dataset.has_directory_bucket()),
            "retention versions requires retention and 1..1000 versions in a general-purpose bucket"
        );
        if let Some(size) = self.delete_batch_size {
            ensure!(
                op == Op::Delete && (1..=1000).contains(&size) && dataset.batch.is_none(),
                "delete batch size requires delete and 1..1000 keys"
            );
            let batches = self.default_requests(op, dataset.objects, dataset.bucket_count());
            ensure!(
                !self.autoterm && self.requests.is_none_or(|n| n <= batches),
                "batch delete permits one pass of at most {batches} requests, optionally cut short by a duration"
            );
        }
        if let Some(limit) = self.live_keys {
            ensure!(
                op == Op::Mixed && !dataset.read_only() && !dataset.write_only,
                "live keys require a writable mixed dataset"
            );
            ensure!(
                self.read_scope.is_none()
                    && self.write_scope.is_none()
                    && (self.key_order.is_none()
                        || self.key_order == Some(KeyOrder::Latest)
                            && self.mixed_weights().delete == 0),
                "live keys require unscoped sampling, latest requires an append-only pool"
            );
            if let Some(pattern) = &dataset.key_pattern {
                pattern.validate(limit)?;
            }
            live::validate(self, dataset.objects, limit, shards)?;
        }
        ensure!(
            !self.first_object || matches!(op, Op::List | Op::ListScan),
            "time to first object requires list or list-scan"
        );
        ensure!(
            self.list_versions.is_none()
                || op == Op::ListScan && !dataset.read_only() && !dataset.has_directory_bucket(),
            "list versions requires list-scan of a run in a general-purpose bucket"
        );
        ensure!(
            self.seed_versions.is_none() || op == Op::VersionedMixed,
            "seed versions requires versioned-mixed"
        );
        ensure!(
            self.pause_s.is_none_or(|s| (1..=86400).contains(&s))
                && !(self.pause_s.is_some() && self.start_at.is_some()),
            "pause must be 1..86400 seconds and cannot be combined with a scheduled start"
        );
        ensure!(
            !self.random_parts || op == Op::Multipart,
            "random parts require multipart reads"
        );
        ensure!(
            !self.ttfb || matches!(op, Op::Get | Op::Range | Op::Multipart),
            "time to first byte requires get, range or multipart"
        );
        ensure!(
            self.read_retries
                .is_none_or(|count| (1..=16).contains(&count)
                    && matches!(op, Op::Get | Op::Range | Op::Stat)),
            "read retries require get, range, or stat and a count in 1..16"
        );
        ensure!(
            self.retry_delay_ms
                .is_none_or(|delay| self.read_retries.is_some() && (1..=60_000).contains(&delay)),
            "retry delay requires read retries and a value in 1..60000 ms"
        );
        if let Some(bucket) = self.copy_to_bucket {
            ensure!(op == Op::Copy, "copy destination requires a copy workload");
            ensure!(
                usize::from(bucket) < dataset.bucket_count(),
                "copy destination exceeds the dataset buckets"
            );
        }
        ensure!(
            !self.fresh_keys || matches!(op, Op::Put | Op::MultipartPut),
            "fresh keys require put or multipart-put"
        );
        ensure!(
            !dataset.write_only || self.fresh_keys,
            "this run requires fresh-key writes"
        );
        ensure!(
            !self.s3tester_legacy
                || (dataset.read_only() && matches!(op, Op::Get | Op::Range) && !self.size_only),
            "--s3tester-legacy requires a discovered GET or range without --size-only"
        );
        ensure!(
            !dataset.read_only()
                || matches!(op, Op::Stat | Op::List | Op::Options | Op::Select)
                || self.size_only
                || self.s3tester_legacy,
            "discovered objects require --size-only or --s3tester-legacy for GET and range reads"
        );
        if self.post {
            ensure!(
                op == Op::Put || (op == Op::Mixed && self.mixed_weights().put > 0),
                "post requires a PUT workload"
            );
            ensure!(
                dataset.archive_class.is_none()
                    && dataset.checksum.is_none()
                    && !dataset.has_managed_encryption()
                    && !dataset.sse_c
                    && !dataset.has_directory_bucket(),
                "post requires a general-purpose bucket and standard object uploads"
            );
        }
        Ok(())
    }

    fn duration(self) -> Option<u64> {
        self.duration_s.or(self.autoterm.then_some(300))
    }

    fn scheduled(self, objects: u64) -> Result<Option<u64>> {
        ensure!(self.requests != Some(0), "request count must be positive");
        ensure!(
            self.request_timeout_ms
                .is_none_or(|ms| (1..=86400000).contains(&ms)),
            "request timeout must be 1..86400000 milliseconds"
        );
        ensure!(
            (1..=8).contains(&self.part_concurrency.unwrap_or(1)),
            "part concurrency must be 1..8"
        );
        ensure!(
            (1..=1000).contains(&self.list_page_size.unwrap_or(1000)),
            "list page size must be 1..1000"
        );
        ensure!(
            self.restore_days.unwrap_or(1) > 0,
            "restore days must be positive"
        );
        ensure!(
            self.end_rate.is_none_or(|end| end <= 1_000_000_000
                && self.rate.is_some()
                && self.duration_s.is_some()
                && !self.poisson
                && !self.autoterm),
            "end-rate requires rate, duration and a deterministic ramp ending at 0..1000000000"
        );
        ensure!(
            self.burst_size
                .is_none_or(|n| n > 0 && self.rate.is_some() && !self.poisson),
            "burst-size requires a positive size and a deterministic rate"
        );
        ensure!(
            !self.poisson || self.rate.is_some(),
            "Poisson arrivals require a rate"
        );
        ensure!(
            self.rate
                .is_none_or(|rate| (1..=1_000_000_000).contains(&rate)),
            "invalid arrival rate"
        );
        ensure!(
            self.autoterm
                || (self.autoterm_window_s.is_none() && self.autoterm_tolerance.is_none()),
            "stability settings require autoterm"
        );
        if self.autoterm {
            let tolerance = self.autoterm_tolerance.unwrap_or(7.5);
            ensure!(
                tolerance.is_finite() && tolerance > 0.0 && tolerance <= 100.0,
                "autoterm tolerance must be greater than 0 and at most 100"
            );
            ensure!(
                (2..=86400).contains(&self.autoterm_window_s.unwrap_or(15)),
                "autoterm window must be 2..86400 seconds"
            );
        }
        match self.duration() {
            Some(seconds) => {
                ensure!(
                    self.requests.is_none(),
                    "choose either requests or duration"
                );
                ensure!(
                    (1..=86400).contains(&seconds),
                    "duration must be 1..86400 seconds"
                );
                let paced = self
                    .rate
                    .filter(|_| !self.poisson)
                    .map(|rate| (seconds * (rate + self.end_rate.unwrap_or(rate))).div_ceil(2));
                let single_pass = self.delete_batch_size.map(|_| objects);
                Ok(paced.into_iter().chain(single_pass).min())
            }
            None => {
                let repeat = self.repeat.unwrap_or(1);
                ensure!(repeat > 0, "repeat must be positive");
                Ok(Some(
                    self.requests
                        .unwrap_or(objects)
                        .checked_mul(u64::from(repeat))
                        .context("repeated request count overflow")?,
                ))
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
struct Mix {
    get: u16,
    put: u16,
    stat: u16,
    list: u16,
    range: u16,
    delete: u16,
}

const PRIME_ABOVE_MAX_MIX_TOTAL: u64 = 1_000_003;

impl Mix {
    fn weights(&self) -> [(Op, u64); 6] {
        [
            (Op::Get, self.get),
            (Op::Put, self.put),
            (Op::Stat, self.stat),
            (Op::List, self.list),
            (Op::Range, self.range),
            (Op::Delete, self.delete),
        ]
        .map(|(op, weight)| (op, u64::from(weight)))
    }

    fn total(&self) -> u64 {
        self.weights().iter().map(|(_, weight)| weight).sum()
    }

    fn pick(&self, index: u64) -> Op {
        let total = self.total();
        let mut slot = index % total * PRIME_ABOVE_MAX_MIX_TOTAL % total;
        for (op, weight) in self.weights() {
            if slot < weight {
                return op;
            }
            slot -= weight;
        }
        unreachable!("slot is below the weight total")
    }
}

impl std::str::FromStr for Mix {
    type Err = anyhow::Error;

    fn from_str(text: &str) -> Result<Self> {
        let mut mix = Mix::default();
        for part in text.split(',') {
            let (op, weight) = part.split_once('=').context("expected op=weight")?;
            let weight = weight.parse()?;
            match op {
                "get" => mix.get = weight,
                "put" => mix.put = weight,
                "stat" => mix.stat = weight,
                "list" => mix.list = weight,
                "range" => mix.range = weight,
                "delete" => mix.delete = weight,
                _ => bail!("unsupported mixed operation {op}"),
            }
        }
        Ok(mix)
    }
}

#[derive(Args, Deserialize)]
#[serde(deny_unknown_fields)]
struct NewRun {
    #[arg(skip)]
    #[serde(skip)]
    cosbench_groups: Vec<cosbench::Group>,
    #[arg(long, required_unless_present = "managed_buckets")]
    bucket: Option<String>,
    /// Create this many disposable buckets named for the run.
    #[arg(long, conflicts_with_all = ["bucket", "additional_buckets"], value_parser = clap::value_parser!(u16).range(1..=256))]
    managed_buckets: Option<u16>,
    #[arg(
        long,
        help = "Partition keys by initial worker number under the run prefix"
    )]
    #[serde(default)]
    prefix_per_worker: bool,
    #[arg(
        long,
        help = "Relative key pattern containing {index}, e.g. logs/item-{index}.dat"
    )]
    key_template: Option<String>,
    #[arg(long, help = "Decimal index width for custom keys, default 16")]
    key_width: Option<u16>,
    /// Add another existing bucket to the dataset. Repeat to add more.
    #[arg(long = "additional-bucket")]
    #[serde(default)]
    additional_buckets: Vec<String>,
    /// Primary URL, a URL range such as http://node{1...3}:9000, or file:PATH.
    #[arg(long)]
    endpoint: Option<String>,
    #[arg(long, help = "Bind S3 connections to this Linux network interface")]
    interface: Option<String>,
    /// Additional endpoint serving the same bucket. Repeat to add more nodes.
    #[arg(long = "peer-endpoint", requires = "endpoint")]
    #[serde(default)]
    peer_endpoints: Vec<String>,
    /// Resolve endpoint hostnames into separate IP endpoints before saving the run.
    #[arg(long, requires = "endpoint", conflicts_with = "virtual_host")]
    #[serde(default)]
    resolve_endpoints: bool,
    /// Separate endpoint for consistency reads and listings against the same bucket.
    #[arg(long)]
    observe_endpoint: Option<String>,
    #[arg(long, default_value = "us-east-1")]
    #[serde(default = "region")]
    region: String,
    #[arg(long, default_value_t = 100)]
    objects: u64,
    /// Objects per Snowball or fan-out batch. Defaults to 16.
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..=1024))]
    batch_size: Option<u16>,
    /// Object size in bytes. Defaults to 4,096.
    #[arg(long)]
    size: Option<usize>,
    /// Lower size bound. Uniform by default, logarithmic with --random-size.
    #[arg(long)]
    min_size: Option<usize>,
    /// Sample seeded SIZE:WEIGHT pairs. Prefix with ranges: for exclusive upper bounds.
    #[arg(long, conflicts_with_all = ["size", "min_size"])]
    size_weights: Option<sizes::Sizes>,
    #[arg(
        long,
        conflicts_with = "size_weights",
        help = "Choose seeded, logarithmically distributed sizes up to --size"
    )]
    #[serde(default)]
    random_size: bool,
    /// Multipart part size in bytes. Defaults to 8 MiB.
    #[arg(long)]
    part_size: Option<usize>,
    /// Minimum multipart part size for seeded variable-length parts.
    #[arg(long, requires = "part_size")]
    min_part_size: Option<usize>,
    /// Write benchmark objects to an archival storage class.
    #[arg(long, value_enum)]
    archive_class: Option<ArchiveClass>,
    /// Request a server-validated checksum on PUT and multipart uploads.
    #[arg(long, value_enum)]
    checksum: Option<integrity::Checksum>,
    /// Ask the server to encrypt benchmark objects with SSE-S3.
    #[arg(long, conflicts_with = "sse_c")]
    #[serde(default)]
    sse_s3: bool,
    #[arg(long, conflicts_with_all = ["sse_s3", "sse_c"], help = "Encrypt objects with the specified SSE-KMS key")]
    sse_kms_key_id: Option<String>,
    /// Ask the server to encrypt objects using S3ANVIL_SSE_CUSTOMER_KEY.
    #[arg(long)]
    #[serde(default)]
    sse_c: bool,
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// Generate zero-filled object payloads.
    #[arg(long)]
    #[serde(default)]
    zero_payload: bool,
    #[arg(long, default_value_t = 8)]
    concurrency: usize,
    #[arg(long)]
    virtual_host: bool,
    /// Origin to use in CORS preflight requests.
    #[arg(long)]
    cors_origin: Option<String>,
    /// Method to request in a CORS preflight. Defaults to GET.
    #[arg(long, requires = "cors_origin", value_enum)]
    cors_method: Option<CorsMethod>,
    #[arg(long, default_value = ".s3anvil")]
    output: PathBuf,
    #[command(flatten)]
    #[serde(default)]
    load: Load,
}

fn region() -> String {
    "us-east-1".into()
}

#[derive(Args)]
struct Existing {
    #[command(flatten)]
    load: Load,
    run: PathBuf,
    #[arg(long, default_value_t = 8)]
    concurrency: usize,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, ValueEnum, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "lowercase")]
enum Op {
    Put,
    Get,
    Stat,
    List,
    #[serde(rename = "list-scan")]
    ListScan,
    Copy,
    Delete,
    Mixed,
    #[value(skip)]
    Update,
    #[value(skip)]
    Scan,
    #[value(skip)]
    #[serde(rename = "read-modify-write")]
    ReadModifyWrite,
    Range,
    Select,
    Options,
    #[serde(rename = "zip-get")]
    ZipGet,
    Snowball,
    Fanout,
    #[serde(rename = "batch-get")]
    BatchGet,
    Restore,
    #[serde(rename = "multipart-put")]
    MultipartPut,
    Multipart,
    Retention,
    Atomic,
    Tagging,
    #[serde(rename = "acl-get")]
    AclGet,
    #[serde(rename = "acl-put")]
    AclPut,
    #[serde(rename = "bucket-acl-get")]
    BucketAclGet,
    #[serde(rename = "bucket-tagging")]
    BucketTagging,
    MultiDelete,
    Append,
    Metadata,
    Versioned,
    #[serde(rename = "versioned-mixed")]
    VersionedMixed,
    Conditional,
    #[serde(rename = "catalog-read")]
    CatalogRead,
    #[serde(rename = "catalog-commits")]
    CatalogCommits,
    #[serde(rename = "catalog-mixed")]
    CatalogMixed,
    #[serde(rename = "catalog-append")]
    CatalogAppend,
    #[serde(rename = "catalog-views")]
    CatalogViews,
    #[serde(rename = "catalog-view-commits")]
    CatalogViewCommits,
    #[serde(rename = "catalog-plan")]
    CatalogPlan,
}

impl Op {
    fn shared_object(self, dataset: &Dataset) -> bool {
        self == Self::Multipart && dataset.objects == 1
    }

    fn batch_kind(self) -> Option<batch::Kind> {
        match self {
            Self::Snowball => Some(batch::Kind::Snowball),
            Self::Fanout => Some(batch::Kind::Fanout),
            _ => None,
        }
    }

    fn is_catalog(self) -> bool {
        matches!(
            self,
            Self::CatalogRead
                | Self::CatalogCommits
                | Self::CatalogMixed
                | Self::CatalogAppend
                | Self::CatalogViews
                | Self::CatalogViewCommits
                | Self::CatalogPlan
        )
    }

    fn validate_dataset(self, dataset: &Dataset) -> Result<()> {
        ensure!(
            !matches!(self, Self::Update | Self::Scan | Self::ReadModifyWrite),
            "use a YCSB mixed preset for this operation"
        );
        ensure!(
            self.is_catalog() == dataset.iceberg,
            "workload does not match the run's dataset type"
        );
        ensure!(
            !dataset.write_only || matches!(self, Self::Put | Self::MultipartPut),
            "this run was prepared for fresh-key writes"
        );
        ensure!(
            dataset.read_only()
                || dataset.size <= MAX_OBJECT_SIZE
                || matches!(
                    self,
                    Self::MultipartPut
                        | Self::Multipart
                        | Self::Get
                        | Self::Range
                        | Self::Stat
                        | Self::List
                        | Self::ListScan
                        | Self::Delete
                        | Self::Restore
                ),
            "objects larger than 64 MiB require multipart upload and streaming or metadata operations"
        );
        ensure!(
            !dataset.read_only()
                || matches!(self, Self::Get | Self::Range | Self::Stat | Self::Options)
                || (self == Self::List && dataset.version_reads())
                || (self == Self::Select && !dataset.version_reads()),
            "unsupported operation on a read-only discovered corpus"
        );
        ensure!(
            self != Self::Select || dataset.select_query.is_some(),
            "select requires discover --select-query"
        );
        ensure!(
            self != Self::Options
                || (dataset.cors_origin.is_some() && !dataset.has_directory_bucket()),
            "options requires a saved CORS origin and a general-purpose bucket"
        );
        ensure!(
            !dataset.sse_c
                || matches!(
                    self,
                    Self::Put
                        | Self::Get
                        | Self::Range
                        | Self::Stat
                        | Self::MultipartPut
                        | Self::Multipart
                        | Self::Copy
                        | Self::Delete
                        | Self::List
                        | Self::ListScan
                        | Self::Mixed
                ),
            "workload does not support SSE-C"
        );
        ensure!(
            dataset.sse_kms_key_id.is_none()
                || !matches!(
                    self,
                    Self::Atomic
                        | Self::Append
                        | Self::Conditional
                        | Self::Metadata
                        | Self::Versioned
                        | Self::VersionedMixed
                ),
            "workload does not support SSE-KMS"
        );
        ensure!(
            self != Self::BucketTagging || dataset.managed_buckets,
            "bucket tagging requires disposable buckets from --managed-buckets"
        );
        ensure!(
            !matches!(self, Self::CatalogViews | Self::CatalogViewCommits) || dataset.iceberg_views,
            "view workloads require --views on iceberg prepare"
        );
        ensure!(
            dataset.zip == (self == Self::ZipGet),
            "workload does not match the run's ZIP dataset"
        );
        ensure!(
            if self == Self::BatchGet {
                dataset.batch.is_some()
            } else {
                dataset.batch.map(|batch| batch.kind) == self.batch_kind()
            },
            "workload does not match the run's batch dataset"
        );
        Ok(())
    }
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct KeyPattern {
    template: String,
    width: u16,
}

impl KeyPattern {
    fn validate(&self, objects: u64) -> Result<()> {
        ensure!(
            (1..=256).contains(&self.width)
                && objects.saturating_sub(1).to_string().len() <= usize::from(self.width),
            "key width must fit all indices and be within 1..256"
        );
        let text = &self.template;
        ensure!(
            text.len() <= 384
                && text.matches("{index}").count() == 1
                && text.split('/').all(|part| !matches!(part, "" | "." | ".."))
                && text
                    .replace("{index}", "")
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_./".contains(&b)),
            "key template needs a single {{index}} in a safe relative path"
        );
        Ok(())
    }
}

#[derive(Serialize, Deserialize, Clone)]
struct Dataset {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    cosbench_groups: Vec<cosbench::Group>,
    version: u8,
    id: String,
    bucket: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    additional_buckets: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    managed_buckets: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    worker_prefixes: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key_pattern: Option<KeyPattern>,
    endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    interface: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    peer_endpoints: Vec<String>,
    #[serde(default)]
    observe_endpoint: Option<String>,
    region: String,
    virtual_host: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cors_origin: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cors_method: Option<CorsMethod>,
    objects: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seed_objects: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    existing_objects: Vec<discover::Object>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    select_query: Option<select::Query>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    anonymous: bool,
    size: usize,
    #[serde(default)]
    min_size: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    size_weights: Option<sizes::Sizes>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    random_size: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    part_size: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    min_part_size: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    archive_class: Option<ArchiveClass>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    checksum: Option<integrity::Checksum>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    sse_s3: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sse_kms_key_id: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    sse_c: bool,
    #[serde(skip)]
    customer_key: Option<std::sync::Arc<integrity::CustomerKey>>,
    seed: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    zero_payload: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    write_only: bool,
    #[serde(skip)]
    write_phase: Option<Uuid>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    iceberg: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    iceberg_views: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    iceberg_data_endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    zip: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    batch: Option<batch::Batch>,
}

impl Dataset {
    fn version_reads(&self) -> bool {
        self.existing_objects
            .first()
            .is_some_and(|o| o.version_id.is_some())
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            !self.region.is_empty()
                && self.region.len() <= 64
                && self
                    .region
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-'),
            "region must use lowercase letters, digits and hyphens"
        );
        if let Some(name) = &self.interface {
            wire::validate_interface(name)?;
            ensure!(!self.iceberg, "interface binding requires an S3 dataset");
        }
        let version = if self.random_size {
            ensure!(
                self.size > 0 && self.size_weights.is_none() && !self.read_only() && !self.iceberg,
                "random size needs a positive maximum and no other size distribution"
            );
            6
        } else if self.interface.is_some() {
            5
        } else if self.worker_prefixes.is_some() {
            4
        } else if self.version_reads() {
            3
        } else if self.sse_kms_key_id.is_some() {
            2
        } else {
            1
        };
        ensure!(
            self.version
                == (if self.key_pattern.is_some() {
                    7
                } else {
                    version
                })
                && Uuid::parse_str(&self.id)?.to_string() == self.id,
            "invalid manifest"
        );
        if let Some(pattern) = &self.key_pattern {
            ensure!(
                !self.read_only() && !self.iceberg && !self.zip,
                "custom keys need a generated S3 dataset"
            );
            pattern.validate(self.objects)?;
        }
        ensure!(
            self.worker_prefixes.is_none_or(|n| (1..=4096).contains(&n)
                && !self.read_only()
                && !self.zip
                && !self.iceberg),
            "invalid worker prefix layout"
        );
        ensure!(
            !self.version_reads()
                || (self.select_query.is_none()
                    && !self.has_directory_bucket()
                    && self.sse_kms_key_id.is_none()),
            "invalid version discovery manifest"
        );
        ensure!(
            self.objects > 0 && self.min_size.unwrap_or(0) <= self.size,
            "expected at least one object and a valid size range"
        );
        if self.read_only() {
            let mut keys = std::collections::HashSet::new();
            ensure!(
                !self.iceberg
                    && !self.zip
                    && self.batch.is_none()
                    && !self.managed_buckets
                    && !self.write_only
                    && self.additional_buckets.is_empty()
                    && self.existing_objects.len() <= 1000000
                    && self.objects == self.existing_objects.len() as u64
                    && self.existing_objects.iter().map(|object| object.size).max()
                        == Some(self.size)
                    && self
                        .existing_objects
                        .iter()
                        .all(|object| !object.key.is_empty()
                            && match &object.version_id {
                                Some(version) => self.version_reads() && !version.is_empty(),
                                None => !self.version_reads(),
                            }
                            && keys.insert((&object.key, &object.version_id))),
                "invalid discovered object catalog in manifest"
            );
        }
        ensure!(
            !self.anonymous || self.read_only(),
            "anonymous access requires a discovered corpus"
        );
        if let Some(query) = &self.select_query {
            ensure!(
                self.read_only() && !self.anonymous && !self.has_directory_bucket(),
                "S3 Select requires authenticated discovery in a general-purpose bucket"
            );
            query.validate()?;
        }
        if let Some(weights) = &self.size_weights {
            ensure!(
                !self.iceberg && self.min_size.is_none() && weights.maximum() == self.size,
                "invalid weighted sizes in manifest"
            );
        }
        if self.part_size.is_some() || self.min_part_size.is_some() {
            ensure!(
                !self.iceberg
                    && !self.zip
                    && self.batch.is_none()
                    && self.part_size.is_some_and(|size| {
                        (5 * 1024 * 1024..=64 * 1024 * 1024).contains(&size)
                            && (5 * 1024 * 1024..=size)
                                .contains(&self.min_part_size.unwrap_or(size))
                    }),
                "multipart part sizes must be between 5 MiB and 64 MiB with the minimum at most the maximum"
            );
        }
        ensure!(
            self.read_only()
                || self.size <= MAX_OBJECT_SIZE
                || (!self.zip
                    && self.batch.is_none()
                    && self.size.div_ceil(self.minimum_part_size()) <= MAX_MULTIPART_PARTS),
            "object size exceeds the multipart limit for the configured minimum part size"
        );
        ensure!(
            self.peer_endpoints.is_empty() || self.endpoint.is_some(),
            "peer endpoints require a primary endpoint"
        );
        if let Some(origin) = &self.cors_origin {
            ensure!(
                !self.iceberg && normalize_origin(origin)? == *origin,
                "invalid CORS origin in manifest"
            );
        }
        ensure!(
            self.cors_method.is_none() || self.cors_origin.is_some(),
            "CORS method requires an origin"
        );
        if self.iceberg {
            ensure!(
                self.endpoint.is_some() && self.size == 0 && self.additional_buckets.is_empty(),
                "expected a catalog endpoint and warehouse"
            );
        }
        if let Some(endpoint) = &self.iceberg_data_endpoint {
            ensure!(self.iceberg, "Iceberg data endpoint requires a catalog run");
            Self::validate_endpoint(endpoint)?;
        }
        ensure!(
            !self.iceberg_views || self.iceberg,
            "views require a catalog run"
        );
        ensure!(
            !self.zip || (!self.iceberg && self.archive_class.is_none()),
            "ZIP preparation requires a regular storage class"
        );
        ensure!(
            (!self.has_managed_encryption() && !self.sse_c && self.checksum.is_none())
                || (!self.iceberg && !self.zip && self.batch.is_none()),
            "checksum and encryption settings require standard object uploads"
        );
        ensure!(
            u8::from(self.sse_s3) + u8::from(self.sse_kms_key_id.is_some()) + u8::from(self.sse_c)
                <= 1,
            "choose one server-side encryption mode"
        );
        ensure!(
            self.sse_kms_key_id
                .as_deref()
                .is_none_or(|key| !key.trim().is_empty()),
            "SSE-KMS key ID cannot be empty"
        );
        ensure!(
            !self.has_directory_bucket() || self.checksum.is_none_or(|c| !c.buffered()),
            "extended checksums require general-purpose buckets"
        );
        if self.sse_c {
            ensure!(
                !self.has_directory_bucket()
                    && self
                        .endpoint
                        .as_ref()
                        .is_some_and(|url| url.starts_with("https://"))
                    && self
                        .peer_endpoints
                        .iter()
                        .all(|url| url.starts_with("https://")),
                "SSE-C requires HTTPS endpoints and a general-purpose bucket"
            );
        }
        if let Some(batch) = self.batch {
            ensure!(
                !self.iceberg && !self.zip && self.archive_class.is_none(),
                "batch workloads require a regular storage class"
            );
            ensure!(
                (1..=1024).contains(&batch.members),
                "batch must have 1..1024 members"
            );
        }
        ensure!(
            self.bucket_count() as u64 <= self.objects,
            "each bucket needs at least one key"
        );
        ensure!(
            self.seed_objects.is_none_or(|objects| {
                (self.bucket_count() as u64..=self.objects).contains(&objects)
                    && !self.iceberg
                    && !self.zip
                    && !self.write_only
                    && !self.read_only()
                    && self.batch.is_none()
            }),
            "invalid prepared object count in manifest"
        );
        if self.managed_buckets {
            ensure!(
                !self.iceberg
                    && self.bucket_count() <= 256
                    && self
                        .buckets()
                        .enumerate()
                        .all(|(index, bucket)| bucket == managed_bucket_name(&self.id, index)),
                "invalid managed bucket names in manifest"
            );
        }
        let mut buckets = std::collections::HashSet::new();
        for bucket in self.buckets() {
            ensure!(
                !bucket.is_empty() && buckets.insert(bucket),
                "empty or duplicate bucket {bucket:?}"
            );
        }
        let mut endpoints = std::collections::HashSet::new();
        for endpoint in self.endpoint.iter().chain(&self.peer_endpoints) {
            ensure!(
                endpoints.insert(Self::validate_endpoint(endpoint)?),
                "duplicate endpoint {endpoint}"
            );
        }
        if let Some(endpoint) = &self.observe_endpoint {
            Self::validate_endpoint(endpoint)?;
        }
        Ok(())
    }

    fn validate_endpoint(endpoint: &str) -> Result<url::Url> {
        ensure!(
            !endpoint.chars().any(char::is_whitespace),
            "endpoint URL contains whitespace"
        );
        let url = url::Url::parse(endpoint)?;
        ensure!(
            matches!(url.scheme(), "http" | "https")
                && url.host().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
                && !diagnostic::sensitive(endpoint),
            "expected an HTTP(S) endpoint without credentials or query"
        );
        Ok(url)
    }

    fn size_for(&self, n: u64) -> usize {
        if self.read_only() {
            return self.existing_objects[n as usize].size;
        }
        if let Some(weights) = &self.size_weights {
            return weights.sample(self.seed ^ n, n);
        }
        if self.random_size {
            return sizes::random_size_between(
                &mut fastrand::Rng::with_seed(self.seed ^ n),
                self.min_size.unwrap_or(0),
                self.size,
            );
        }
        self.min_size.map_or(self.size, |min| {
            fastrand::Rng::with_seed(self.seed ^ n).usize(min..=self.size)
        })
    }

    fn maximum_part_size(&self) -> usize {
        self.part_size.unwrap_or(8 * 1024 * 1024)
    }

    fn minimum_part_size(&self) -> usize {
        self.min_part_size
            .unwrap_or_else(|| self.maximum_part_size())
    }

    fn minimum_size(&self) -> usize {
        if self.random_size {
            return self.min_size.unwrap_or(0).saturating_add(1).min(self.size);
        }
        if let Some(size) = self.existing_objects.iter().map(|object| object.size).min() {
            return size;
        }
        self.size_weights
            .as_ref()
            .map_or_else(|| self.min_size.unwrap_or(self.size), sizes::Sizes::minimum)
    }

    fn randomize_payload(&self, seed: u64, bytes: &mut [u8]) {
        if !self.zero_payload {
            payload::fill(seed, bytes);
        }
    }

    fn key(&self, n: u64) -> String {
        let mut out = String::with_capacity(self.id.len() + 32);
        self.write_key_into(n, &mut out);
        out
    }

    fn write_key_into(&self, n: u64, out: &mut String) {
        out.clear();
        if self.read_only() {
            out.push_str(&self.existing_objects[n as usize].key);
            return;
        }
        use std::fmt::Write;
        out.push_str("s3anvil/");
        out.push_str(&self.id);
        out.push('/');
        if let Some(phase) = self.write_phase {
            write!(out, "writes/{phase}/").unwrap();
        }
        if let Some(workers) = self.worker_prefixes {
            let prefix = (n % u64::from(workers)) as u16;
            const HEX: &[u8; 16] = b"0123456789abcdef";
            let digits = [
                HEX[((prefix >> 12) & 0xf) as usize],
                HEX[((prefix >> 8) & 0xf) as usize],
                HEX[((prefix >> 4) & 0xf) as usize],
                HEX[(prefix & 0xf) as usize],
                b'/',
            ];
            out.push_str(std::str::from_utf8(&digits).unwrap());
        }
        if let Some(pattern) = &self.key_pattern {
            let index = format!("{n:0width$}", width = usize::from(pattern.width));
            out.push_str(&pattern.template.replace("{index}", &index));
        } else {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            let mut buf = [0u8; 16];
            for (i, slot) in buf.iter_mut().enumerate() {
                *slot = HEX[((n >> ((15 - i) * 4)) & 0xf) as usize];
            }
            out.push_str(std::str::from_utf8(&buf).unwrap());
        }
    }

    fn key_index(&self, name: &str) -> Result<u64> {
        if let Some(pattern) = &self.key_pattern {
            let (_, suffix) = pattern
                .template
                .split_once("{index}")
                .context("missing index")?;
            let start = name.strip_suffix(suffix).context("invalid key suffix")?;
            let index = start
                .len()
                .checked_sub(usize::from(pattern.width))
                .context("short key")?;
            Ok(start.get(index..).context("invalid key")?.parse()?)
        } else {
            let (_, suffix) = name.rsplit_once('/').context("key outside run")?;
            Ok(u64::from_str_radix(suffix, 16)?)
        }
    }

    fn prefix(&self) -> String {
        format!("s3anvil/{}/", self.id)
    }

    fn buffer_size(&self) -> usize {
        if self.read_only() {
            return 0;
        }
        self.batch
            .map_or(self.size, |batch| batch.buffered_size(self.size))
    }

    fn buckets(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.bucket.as_str())
            .chain(self.additional_buckets.iter().map(String::as_str))
    }

    fn bucket_count(&self) -> usize {
        self.additional_buckets.len() + 1
    }

    fn read_only(&self) -> bool {
        !self.existing_objects.is_empty()
    }

    fn has_directory_bucket(&self) -> bool {
        self.buckets().any(is_directory_bucket)
    }

    fn stored_checksum(&self) -> Option<integrity::Checksum> {
        self.checksum.filter(|c| *c != integrity::Checksum::Md5)
    }

    fn start_new_run(&mut self) {
        self.id = Uuid::new_v4().to_string();
        // The buckets still belong to the original run, so only its cleanup may delete them.
        self.managed_buckets = false;
    }

    fn has_managed_encryption(&self) -> bool {
        self.sse_s3 || self.sse_kms_key_id.is_some()
    }

    fn encryption(&self) -> Option<aws_sdk_s3::types::ServerSideEncryption> {
        use aws_sdk_s3::types::ServerSideEncryption;
        if self.sse_kms_key_id.is_some() {
            Some(ServerSideEncryption::AwsKms)
        } else {
            self.sse_s3.then_some(ServerSideEncryption::Aes256)
        }
    }

    fn verify_encryption(
        &self,
        reported: Option<&aws_sdk_s3::types::ServerSideEncryption>,
        kms_key: Option<&str>,
    ) -> Result<()> {
        if let Some(expected) = self.encryption() {
            ensure!(
                reported == Some(&expected),
                "object response missing {} encryption metadata",
                expected.as_str()
            );
        }
        if let Some(expected) = &self.sse_kms_key_id {
            let actual = kms_key.context("object response missing SSE-KMS key ID")?;
            let alias = expected.starts_with("alias/") || expected.contains(":alias/");
            let key_arn = actual.rsplit_once(":key/").is_some_and(|(arn, key)| {
                !key.is_empty()
                    && arn.starts_with("arn:")
                    && arn.contains(":kms:")
                    && (alias || key == expected)
            });
            ensure!(
                actual == expected || key_arn,
                "object response has a different SSE-KMS key ID"
            );
        }
        Ok(())
    }

    fn verify_customer_key(&self, algorithm: Option<&str>, md5: Option<&str>) -> Result<()> {
        if let Some(key) = &self.customer_key {
            key.verify(algorithm, md5)?;
        }
        Ok(())
    }

    fn bucket_index(&self, n: u64) -> usize {
        (n % self.bucket_count() as u64) as usize
    }

    fn bucket_for(&self, n: u64) -> &str {
        self.bucket_at(self.bucket_index(n))
    }

    fn bucket_at(&self, index: usize) -> &str {
        match index {
            0 => &self.bucket,
            index => &self.additional_buckets[index - 1],
        }
    }

    fn observer(&self, writer: &Client) -> Client {
        match &self.observe_endpoint {
            Some(endpoint) => {
                Client::from_conf(writer.config().to_builder().endpoint_url(endpoint).build())
            }
            None => writer.clone(),
        }
    }

    async fn client(&self) -> Result<Client> {
        self.client_for(None).await
    }

    async fn client_for(&self, profile: Option<&str>) -> Result<Client> {
        ensure!(
            !self.anonymous || profile.is_none(),
            "anonymous access cannot use a named profile"
        );
        let loader = aws_config::defaults(BehaviorVersion::latest())
            .region(Region::new(self.region.clone()))
            .retry_config(RetryConfig::standard().with_max_attempts(1));
        let config = if self.anonymous {
            loader.no_credentials()
        } else if let Some(name) = profile {
            ensure!(!name.trim().is_empty(), "empty AWS profile");
            loader.credentials_provider(
                aws_config::profile::ProfileFileCredentialsProvider::builder()
                    .profile_name(name)
                    .build(),
            )
        } else {
            loader
        }
        .load()
        .await;
        let mut builder = aws_sdk_s3::config::Builder::from(&config)
            .force_path_style(!self.virtual_host && !self.has_directory_bucket());
        if self.anonymous {
            builder = builder.allow_no_auth();
        }
        if let Some(url) = self
            .iceberg_data_endpoint
            .as_ref()
            .or(self.endpoint.as_ref())
        {
            builder = builder.endpoint_url(url);
        }
        let bundle = std::env::var_os("AWS_CA_BUNDLE");
        if bundle.is_some() || self.interface.is_some() {
            use aws_smithy_http_client::{
                Builder, Connector,
                tls::{Provider, TlsContext, TrustStore, rustls_provider::CryptoMode},
            };
            let mut roots = TrustStore::default();
            if let Some(path) = bundle {
                roots = roots.with_pem_certificate(fs::read(path).context("read AWS_CA_BUNDLE")?);
            }
            let tls = TlsContext::builder().with_trust_store(roots).build()?;
            #[cfg(target_os = "linux")]
            let interface = self.interface.clone();
            builder = builder.http_client(Builder::new().build_with_connector_fn(
                move |settings, runtime| {
                    let mut connector = Connector::builder();
                    connector.set_connector_settings(settings.cloned());
                    if let Some(runtime) = runtime {
                        connector.set_sleep_impl(runtime.sleep_impl());
                    }
                    #[cfg(target_os = "linux")]
                    if let Some(name) = &interface {
                        connector.set_interface(name);
                    }
                    connector
                        .tls_provider(Provider::Rustls(CryptoMode::AwsLc))
                        .tls_context(tls.clone())
                        .build()
                },
            ));
        }
        Ok(Client::from_conf(builder.build()))
    }
}

fn read<T: DeserializeOwned>(path: &Path) -> Result<T> {
    serde_json::from_reader(fs::File::open(path).with_context(|| path.display().to_string())?)
        .with_context(|| path.display().to_string())
}

fn save<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let temp = path.with_extension(format!("{}.tmp", Uuid::new_v4()));
    let written = (|| -> Result<()> {
        let mut file = fs::File::create_new(&temp)?;
        serde_json::to_writer_pretty(&mut file, value)?;
        file.sync_all()?;
        fs::rename(&temp, path)?;
        Ok(())
    })();
    let written = match written.is_err().then(|| fs::remove_file(&temp)) {
        Some(Err(error)) if error.kind() != std::io::ErrorKind::NotFound => {
            written.with_context(|| format!("left {} behind: {error}", temp.display()))
        }
        _ => written,
    };
    written.with_context(|| format!("cannot save {}", path.display()))
}

fn lock(path: &Path) -> Result<fs::File> {
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path.join("run.lock"))?;
    file.try_lock()
        .context("another process is using this run")?;
    Ok(file)
}

fn open(path: &Path) -> Result<Dataset> {
    let dataset: Dataset = read(&path.join("manifest.json"))?;
    dataset.validate()?;
    Ok(dataset)
}

fn init_run(output: &Path, dataset: &Dataset) -> Result<(PathBuf, fs::File)> {
    let dir = output.join(&dataset.id);
    fs::create_dir_all(output)?;
    fs::create_dir(&dir)?;
    let lock = lock(&dir)?;
    save(&dir.join("manifest.json"), dataset)?;
    println!("{}", dir.display());
    Ok((dir, lock))
}

async fn create(
    args: NewRun,
    phases: Vec<scenario::Stage>,
    warmup: Vec<scenario::Stage>,
    cleanup: bool,
    seed_objects: Option<u64>,
    limits: scenario::Limits,
) -> Result<()> {
    let stop = STOP.subscribe();
    let phases: Vec<_> = phases
        .into_iter()
        .map(|stage| stage.resolve(&args))
        .collect();
    let mut warmup: Vec<_> = warmup
        .into_iter()
        .map(|stage| stage.resolve(&args))
        .collect();
    let mut args = args;
    args.concurrency = phases[0][0].concurrency;
    let (mut dataset, output) = standard_dataset(args, phases[0][0].op.batch_kind()).await?;
    ensure!(
        dataset.part_size.is_none()
            || phases
                .iter()
                .flatten()
                .any(|phase| phase.op == Op::MultipartPut),
        "part size requires a multipart-put phase"
    );
    dataset.write_only = phases[0][0].load.fresh_keys;
    dataset.seed_objects = seed_objects;
    if phases[0][0].op == Op::ZipGet {
        zip_workload::configure(&mut dataset)?;
    }
    let preparation = seed_objects
        .map(|objects| {
            let first = &phases[0][0];
            ensure!(
                matches!(first.op, Op::Put | Op::MultipartPut)
                    && Load {
                        pause_s: None,
                        ..first.load
                    } == Load::default(),
                "partial preparation requires an unpaced first PUT phase"
            );
            ensure!(objects <= dataset.objects, "seed count exceeds the dataset");
            let mut subset = dataset.clone();
            subset.objects = objects;
            subset.seed_objects = None;
            subset.validate()?;
            Ok::<_, anyhow::Error>(subset)
        })
        .transpose()?;
    for (index, stage) in phases.iter().chain(&warmup).enumerate() {
        let dataset = if index == 0 {
            preparation.as_ref().unwrap_or(&dataset)
        } else {
            &dataset
        };
        let concurrency = stage.iter().fold(0usize, |total, group| {
            total.saturating_add(group.concurrency)
        });
        engine::validate_concurrency(concurrency)?;
        let mut bytes = 0usize;
        for phase in stage {
            let scheduled = if phase.agents.is_empty() {
                phase.load.scoped_keys(phase.op, dataset, (0, 1))?;
                engine::validate_phase(dataset, phase.op, phase.load, phase.concurrency, 1)?
            } else {
                cluster::validate_phase(
                    dataset,
                    phase.op,
                    phase.load,
                    phase.concurrency,
                    &phase.agents,
                )?
            };
            let limit = scheduled
                .and_then(|count| usize::try_from(count).ok())
                .unwrap_or(usize::MAX);
            bytes = bytes.saturating_add(engine::phase_buffers(
                dataset,
                phase.op,
                &phase.load,
                phase.concurrency.min(limit),
            ));
        }
        engine::validate_buffers(bytes)?;
    }
    let first = &phases[0][0];
    let prepare_first = !dataset.zip
        && !first.load.fresh_keys
        && (first.load.rate.is_some()
            || first.load.requests.is_some()
            || first.load.duration().is_some());
    if limits != Default::default() {
        limits.check(&dataset, &phases, &warmup, prepare_first, cleanup, None)?;
        if limits.preview {
            return Ok(());
        }
    }
    let (dir, _lock) = init_run(&output, &dataset)?;
    let client = std::sync::Arc::new(tokio::sync::OnceCell::new());
    let phases_result = limits
        .execute(async {
            ensure!(!*stop.borrow(), scenario::Interrupted);
            if dataset.managed_buckets {
                let sdk = client.get_or_try_init(|| dataset.client()).await?;
                engine::create_buckets(sdk, &dataset).await?;
            }
            let first = &phases[0][0];
            ensure!(!*stop.borrow(), scenario::Interrupted);
            if dataset.zip {
                let sdk = client.get_or_try_init(|| dataset.client()).await?;
                zip_workload::upload(sdk, &dataset, &dir).await?;
            } else if prepare_first {
                let prepare = dir.join("prepare");
                fs::create_dir(&prepare)?;
                engine::run(
                    &client,
                    &prepare,
                    &dataset,
                    first.op,
                    first.concurrency,
                    Load::default(),
                )
                .await?;
            }
            for (i, stage) in phases.into_iter().enumerate() {
                ensure!(!*stop.borrow(), scenario::Interrupted);
                let targets = if i == 0 {
                    preparation.as_ref().unwrap_or(&dataset)
                } else {
                    &dataset
                };
                scenario::run_stage(stage, &client, targets, &dir, i).await?;
                if i == 0 && !warmup.is_empty() {
                    let warmup_dir = dir.join("warmup");
                    fs::create_dir(&warmup_dir)?;
                    for (i, stage) in std::mem::take(&mut warmup).into_iter().enumerate() {
                        ensure!(!*stop.borrow(), scenario::Interrupted);
                        scenario::run_stage(stage, &client, &dataset, &warmup_dir, i).await?;
                    }
                }
            }
            Ok(())
        })
        .await;
    let cleaned = async {
        if cleanup {
            let client = client.get_or_try_init(|| dataset.client()).await?;
            engine::clean(client, &dataset, false).await?;
        }
        Ok::<(), anyhow::Error>(())
    }
    .await;
    if let Err(error) = cleaned {
        let context = format!("clean {}", dir.display());
        return match phases_result {
            Ok(()) => Err(error).context(context),
            Err(phase) => Err(error).context(format!("{context} after scenario failed: {phase:#}")),
        };
    }
    phases_result
}

async fn standard_dataset(
    args: NewRun,
    batch_kind: Option<batch::Kind>,
) -> Result<(Dataset, PathBuf)> {
    ensure!(
        args.batch_size.is_none() || batch_kind.is_some(),
        "batch size requires snowball or fanout"
    );
    ensure!(
        !(args.resolve_endpoints && args.virtual_host),
        "DNS expansion requires path-style addressing"
    );
    let (endpoint, peer_endpoints) =
        endpoints::resolve(args.endpoint, args.peer_endpoints, args.resolve_endpoints).await?;
    let id = Uuid::new_v4().to_string();
    ensure!(
        args.size_weights.is_none() || (args.size.is_none() && args.min_size.is_none()),
        "size weights cannot be combined with a size or minimum size"
    );
    let size = args
        .size_weights
        .as_ref()
        .map_or_else(|| args.size.unwrap_or(4096), sizes::Sizes::maximum);
    let (bucket, additional_buckets) = match args.managed_buckets {
        Some(count) => {
            ensure!(
                (1..=256).contains(&count)
                    && args.bucket.is_none()
                    && args.additional_buckets.is_empty(),
                "managed_buckets must be 1..256 and cannot be combined with bucket names"
            );
            (
                managed_bucket_name(&id, 0),
                (1..usize::from(count))
                    .map(|index| managed_bucket_name(&id, index))
                    .collect(),
            )
        }
        None => (
            args.bucket.context("bucket is required")?,
            args.additional_buckets,
        ),
    };
    let dataset = Dataset {
        cosbench_groups: args.cosbench_groups,
        interface: args.interface.clone(),
        key_pattern: (args.key_template.is_some() || args.key_width.is_some()).then(|| {
            KeyPattern {
                template: args
                    .key_template
                    .clone()
                    .unwrap_or_else(|| "{index}".into()),
                width: args.key_width.unwrap_or(16),
            }
        }),
        version: if args.key_template.is_some() || args.key_width.is_some() {
            7
        } else if args.random_size {
            6
        } else if args.interface.is_some() {
            5
        } else if args.prefix_per_worker {
            4
        } else if args.sse_kms_key_id.is_some() {
            2
        } else {
            1
        },
        worker_prefixes: args
            .prefix_per_worker
            .then(|| u16::try_from(args.concurrency))
            .transpose()?,
        id,
        endpoint,
        peer_endpoints,
        observe_endpoint: args.observe_endpoint,
        region: args.region,
        virtual_host: args.virtual_host,
        cors_origin: args
            .cors_origin
            .as_deref()
            .map(normalize_origin)
            .transpose()?,
        cors_method: args.cors_method,
        bucket,
        additional_buckets,
        managed_buckets: args.managed_buckets.is_some(),
        objects: args.objects,
        seed_objects: None,
        existing_objects: Vec::new(),
        select_query: None,
        anonymous: false,
        size,
        min_size: args.min_size,
        size_weights: args.size_weights,
        random_size: args.random_size,
        part_size: args.part_size,
        min_part_size: args.min_part_size,
        archive_class: args.archive_class,
        checksum: args.checksum,
        sse_s3: args.sse_s3,
        sse_kms_key_id: args.sse_kms_key_id,
        sse_c: args.sse_c,
        customer_key: None,
        seed: args.seed,
        zero_payload: args.zero_payload,
        write_only: false,
        write_phase: None,
        iceberg: false,
        iceberg_views: false,
        iceberg_data_endpoint: None,
        zip: false,
        batch: batch_kind.map(|kind| batch::Batch {
            kind,
            members: args.batch_size.unwrap_or(16),
        }),
    };
    dataset.validate()?;
    Ok((dataset, args.output))
}

fn managed_bucket_name(id: &str, index: usize) -> String {
    format!("s3anvil-{id}-{index}")
}

fn is_directory_bucket(bucket: &str) -> bool {
    bucket.ends_with("--x-s3")
}

fn normalize_origin(origin: &str) -> Result<String> {
    let url = Dataset::validate_endpoint(origin)?;
    ensure!(
        url.path() == "/",
        "CORS origin must contain only the scheme, host and port"
    );
    Ok(url.origin().ascii_serialization())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    run_cli().await.map_err(|error| {
        let message = format!("{error:#}");
        if diagnostic::sensitive(&message) {
            anyhow::anyhow!("[sensitive diagnostic redacted]")
        } else {
            error
        }
    })
}

async fn run_cli() -> Result<()> {
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = interrupt.recv() => {}
                _ = terminate.recv() => {}
            }
            if STOP.receiver_count() == 0 || STOP.send_replace(true) {
                std::process::exit(130);
            }
        }
    });
    let cli = Cli::parse();
    if let Some(address) = cli.prometheus_listen {
        ensure!(
            matches!(cli.command, Command::Bench { .. } | Command::Test(_)),
            "live Prometheus metrics require bench or test"
        );
        return metrics::monitor(address, execute(cli.command)).await;
    }
    execute(cli.command).await
}

async fn execute(command: Command) -> Result<()> {
    match command {
        Command::Sweep(args) => sweep::run(*args).await,
        Command::Netbench(args) => netbench::run(args).await,
        Command::RunWarp(args) => scenario::warp::run(args).await,
        Command::RunCosbench(args) => match cosbench::run(args).await {
            Err(error) if error.is::<scenario::Interrupted>() => std::process::exit(130),
            result => result,
        },
        Command::ServeCosbench(args) => cosbench_control::run(args).await,
        Command::Discover(args) => discover::run(args).await,
        Command::Bench {
            operation: Work::Put(args),
        } => {
            create(
                *args,
                vec![scenario::Stage::Operation(Op::Put)],
                vec![],
                false,
                None,
                Default::default(),
            )
            .await
        }
        Command::Bench {
            operation: Work::MultipartPut(args),
        } => {
            create(
                *args,
                vec![scenario::Stage::Operation(Op::MultipartPut)],
                vec![],
                false,
                None,
                Default::default(),
            )
            .await
        }
        Command::Run {
            scenario,
            variables,
            limits,
        } => scenario::run(&scenario, variables, limits).await,
        Command::Bench {
            operation: Work::ZipPrepare(args),
        } => zip_workload::prepare(*args).await,
        Command::Bench {
            operation: Work::Snowball(args),
        } => {
            create(
                *args,
                vec![scenario::Stage::Operation(Op::Snowball)],
                vec![],
                false,
                None,
                Default::default(),
            )
            .await
        }
        Command::Bench {
            operation: Work::Fanout(args),
        } => {
            create(
                *args,
                vec![scenario::Stage::Operation(Op::Fanout)],
                vec![],
                false,
                None,
                Default::default(),
            )
            .await
        }
        Command::Tenants(args) => tenants::run(args).await,
        Command::Capabilities(args) => audit::capabilities(args).await,
        Command::Model(args) => audit::model(args, None).await,
        Command::Differential(args) => {
            audit::model(args.model, Some((args.candidate, args.candidate_profile))).await
        }
        Command::Gate(args) => gate::run(args),
        Command::Suite { run, extended } => {
            let _lock = lock(&run)?;
            let d = open(&run)?;
            ensure!(
                !d.iceberg
                    && !d.zip
                    && !d.write_only
                    && !d.read_only()
                    && !d.sse_c
                    && d.batch.is_none(),
                "suite requires a regular S3 dataset"
            );
            let client = d.client().await?;
            let basic = checks::suite(&client, &d).await;
            if extended {
                return basic.and(conformance::run(&client, &d).await);
            }
            basic
        }
        Command::Iceberg { command } => iceberg::run(command).await,
        Command::AtomicPool(args) => checks::pool::run(args).await,
        Command::SharedUpload(args) => shared_upload::run(args).await,
        Command::UploadAgent => shared_upload::agent().await,
        Command::Agent => cluster::agent().await,
        Command::Distributed {
            op,
            workload,
            agents,
        } => tokio::task::spawn_blocking(move || cluster::coordinate(op, workload, agents)).await?,
        Command::Clean {
            run,
            bypass_governance,
        } => {
            let _lock = lock(&run)?;
            let d = open(&run)?;
            ensure!(!d.read_only(), "discovered objects are read-only");
            if d.iceberg {
                ensure!(
                    !bypass_governance,
                    "governance bypass requires an S3 dataset"
                );
                return iceberg::clean(&d).await;
            }
            engine::clean(&d.client().await?, &d, bypass_governance).await
        }
        Command::ImportWarp { trace } => report::warp(&trace),
        Command::MergeWarp { output, traces } => warp_merge::merge(&traces, &output),
        Command::Replay(args) => replay::run(args).await,
        Command::AnalyzeTrace(args) => report::trace::analyze(args),
        Command::Analyze { result } => read::<report::ResultFile>(&result)?.print(),
        Command::Serve { run, listen } => serve::run(run, listen).await,
        Command::Profile(args) => profile::run(args).await,
        Command::ExportInflux {
            result,
            endpoint,
            org,
            bucket,
        } => influx::export(&result, endpoint, org, bucket).await,
        Command::Merge { results } => report::merge(&results),
        Command::Compare {
            baseline,
            candidate,
            limits,
        } => report::compare(read(&baseline)?, read(&candidate)?, limits),
        command => {
            let verify_dataset = matches!(&command, Command::Test(_));
            let (op, args) = match command {
                Command::Test(e) => {
                    ensure!(
                        !e.load.size_only
                            && matches!(
                                e.load.key_order,
                                None | Some(KeyOrder::Sequential | KeyOrder::Shuffled)
                            )
                            && e.load.rate.is_none()
                            && e.load.repeat.is_none()
                            && e.load.requests.is_none()
                            && e.load.duration().is_none(),
                        "test verifies every object exactly once"
                    );
                    (Op::Get, e)
                }
                Command::Bench {
                    operation: Work::Get(e),
                } => (Op::Get, e),
                Command::Bench {
                    operation: Work::Stat(e),
                } => (Op::Stat, e),
                Command::Bench {
                    operation: Work::List(e),
                } => (Op::List, e),
                Command::Bench {
                    operation: Work::ListScan(e),
                } => (Op::ListScan, e),
                Command::Bench {
                    operation: Work::Copy(e),
                } => (Op::Copy, e),
                Command::Bench {
                    operation: Work::Delete(e),
                } => (Op::Delete, e),
                Command::Bench {
                    operation: Work::Mixed(e),
                } => (Op::Mixed, e),
                Command::Bench {
                    operation: Work::Range(e),
                } => (Op::Range, e),
                Command::Bench {
                    operation: Work::Select(e),
                } => (Op::Select, e),
                Command::Bench {
                    operation: Work::Options(e),
                } => (Op::Options, e),
                Command::Bench {
                    operation: Work::ZipGet(e),
                } => (Op::ZipGet, e),
                Command::Bench {
                    operation: Work::BatchGet(e),
                } => (Op::BatchGet, e),
                Command::Bench {
                    operation: Work::Restore(e),
                } => (Op::Restore, e),
                Command::Bench {
                    operation: Work::Atomic(e),
                } => (Op::Atomic, e),
                Command::Bench {
                    operation: Work::Tagging(e),
                } => (Op::Tagging, e),
                Command::Bench {
                    operation: Work::AclGet(e),
                } => (Op::AclGet, e),
                Command::Bench {
                    operation: Work::AclPut(e),
                } => (Op::AclPut, e),
                Command::Bench {
                    operation: Work::BucketAclGet(e),
                } => (Op::BucketAclGet, e),
                Command::Bench {
                    operation: Work::BucketTagging(e),
                } => (Op::BucketTagging, e),
                Command::Bench {
                    operation: Work::Conditional(e),
                } => (Op::Conditional, e),
                Command::Bench {
                    operation: Work::Versioned(e),
                } => (Op::Versioned, e),
                Command::Bench {
                    operation: Work::VersionedMixed(e),
                } => (Op::VersionedMixed, e),
                Command::Bench {
                    operation: Work::Metadata(e),
                } => (Op::Metadata, e),
                Command::Bench {
                    operation: Work::Append(e),
                } => (Op::Append, e),
                Command::Bench {
                    operation: Work::MultiDelete(e),
                } => (Op::MultiDelete, e),
                Command::Bench {
                    operation: Work::Multipart(e),
                } => (Op::Multipart, e),
                Command::Bench {
                    operation: Work::Retention(e),
                } => (Op::Retention, e),
                _ => unreachable!(),
            };
            let _lock = lock(&args.run)?;
            let mut d = open(&args.run)?;
            if verify_dataset && let Some(objects) = d.seed_objects {
                d.objects = objects;
            }
            let op = match (verify_dataset, d.zip, d.batch) {
                (true, true, _) => Op::ZipGet,
                (true, _, Some(_)) => Op::BatchGet,
                _ => op,
            };
            op.validate_dataset(&d)?;
            engine::run(
                &tokio::sync::OnceCell::new(),
                &args.run,
                &d,
                op,
                args.concurrency,
                args.load,
            )
            .await
        }
    }
}
