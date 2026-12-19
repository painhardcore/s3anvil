use crate::{Dataset, STOP, diagnostic, engine, gate, init_run, open, save};
use anyhow::{Context, Result, ensure};
use aws_sdk_s3::{
    Client,
    error::{ProvideErrorMetadata, SdkError},
    primitives::ByteStream,
};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

#[derive(clap::Args)]
pub struct Capabilities {
    run: PathBuf,
    #[arg(long)]
    profile: Option<String>,
    #[arg(
        long,
        help = "Also run the compatibility suite on disposable keys in the same bucket"
    )]
    probe: bool,
    #[arg(
        long = "require",
        help = "Require this named check to be enabled and passing"
    )]
    required: Vec<String>,
    #[arg(long)]
    junit: Option<PathBuf>,
}

#[derive(clap::Args)]
pub struct Model {
    run: PathBuf,
    #[arg(long)]
    profile: Option<String>,
    #[arg(long, default_value_t = 42)]
    seed: u64,
    #[arg(long,default_value_t=100,value_parser=clap::value_parser!(u32).range(1..=100000))]
    steps: u32,
    #[arg(long,default_value_t=8,value_parser=clap::value_parser!(u16).range(1..=1000))]
    keys: u16,
    #[arg(long)]
    junit: Option<PathBuf>,
}

#[derive(clap::Args)]
pub struct Differential {
    #[command(flatten)]
    pub model: Model,
    pub candidate: PathBuf,
    #[arg(long)]
    pub candidate_profile: Option<String>,
}

fn isolated(path: &Path, keys: u16, seed: u64) -> Result<Dataset> {
    let mut d = open(path)?;
    ensure!(
        !d.read_only()
            && d.bucket_count() == 1
            && !d.managed_buckets
            && !d.iceberg
            && !d.zip
            && !d.write_only
            && d.batch.is_none()
            && d.archive_class.is_none()
            && !d.sse_c
            && !d.has_managed_encryption()
            && !d.has_directory_bucket()
            && d.worker_prefixes.is_none()
            && !d.random_size
            && d.peer_endpoints.is_empty()
            && d.observe_endpoint.is_none(),
        "active checks need one standard writable bucket and endpoint with default encryption"
    );
    d.id = uuid::Uuid::new_v4().to_string();
    d.objects = keys.into();
    d.seed = seed;
    d.seed_objects = None;
    d.size = 4096;
    d.min_size = None;
    d.size_weights = None;
    d.part_size = None;
    d.min_part_size = None;
    d.checksum = None;
    d.zero_payload = false;
    d.validate()?;
    Ok(d)
}

fn classify<T, E: ProvideErrorMetadata>(
    case: &str,
    result: std::result::Result<T, SdkError<E>>,
) -> Value {
    match result {
        Ok(_) => json!({"case":case,"status":"supported"}),
        Err(e) => {
            let http = e.raw_response().map(|r| r.status().as_u16());
            let code = e.code().unwrap_or_default();
            let status = match (http, code) {
                (Some(401 | 403), _) | (_, "AccessDenied") => "denied",
                (Some(405 | 501), _) | (_, "NotImplemented" | "UnsupportedOperation") => {
                    "unsupported"
                }
                (
                    Some(404),
                    "NoSuchCORSConfiguration"
                    | "NoSuchBucketPolicy"
                    | "NoSuchLifecycleConfiguration"
                    | "NoSuchTagSet"
                    | "ReplicationConfigurationNotFoundError"
                    | "NoSuchWebsiteConfiguration"
                    | "ObjectLockConfigurationNotFoundError"
                    | "ServerSideEncryptionConfigurationNotFoundError"
                    | "NoSuchPublicAccessBlockConfiguration"
                    | "OwnershipControlsNotFoundError",
                ) => "disabled",
                _ => "fail",
            };
            json!({"case":case,"status":status,"http_status":http,"code":diagnostic::clean(code.to_owned())})
        }
    }
}

async fn inspect(client: &Client, bucket: &str) -> Vec<Value> {
    let version = client.get_bucket_versioning().bucket(bucket).send().await;
    let mut versioning = match version {
        Ok(v) => {
            json!({"case":"versioning","status":if v.status().is_some_and(|s|s.as_str()=="Enabled"){"supported"}else{"disabled"}})
        }
        Err(e) => classify::<(), _>("versioning", Err(e)),
    };
    versioning["bucket"] = json!(bucket);
    let mut rows = vec![versioning];
    macro_rules! query {
        ($name:literal,$api:ident) => {
            if !*STOP.borrow() {
                rows.push(classify($name, client.$api().bucket(bucket).send().await));
            }
        };
    }
    query!("head-bucket", head_bucket);
    query!("location", get_bucket_location);
    query!("encryption", get_bucket_encryption);
    query!("object-lock", get_object_lock_configuration);
    query!("cors", get_bucket_cors);
    query!("lifecycle", get_bucket_lifecycle_configuration);
    query!("replication", get_bucket_replication);
    query!("tags", get_bucket_tagging);
    query!("policy", get_bucket_policy);
    query!("acl", get_bucket_acl);
    query!("public-access-block", get_public_access_block);
    query!("ownership-controls", get_bucket_ownership_controls);
    query!("website", get_bucket_website);
    query!("notifications", get_bucket_notification_configuration);
    let prefix = format!("s3anvil/{}/", uuid::Uuid::new_v4());
    if !*STOP.borrow() {
        rows.push(classify(
            "list-v2",
            client
                .list_objects_v2()
                .bucket(bucket)
                .prefix(&prefix)
                .max_keys(1)
                .send()
                .await,
        ));
        rows.push(classify(
            "list-versions",
            client
                .list_object_versions()
                .bucket(bucket)
                .prefix(&prefix)
                .max_keys(1)
                .send()
                .await,
        ));
        rows.push(classify(
            "list-uploads",
            client
                .list_multipart_uploads()
                .bucket(bucket)
                .prefix(prefix)
                .max_uploads(1)
                .send()
                .await,
        ));
    }
    rows
}

async fn probe(client: &Client, d: &Dataset) -> Result<Vec<Value>> {
    engine::single_request(client, d, crate::Op::Put, 0, None).await?;
    let mut rows = crate::checks::cases(client, d).await?;
    rows.extend(crate::conformance::cases(client, d).await?);
    Ok(rows)
}

pub async fn capabilities(args: Capabilities) -> Result<()> {
    let _stop = STOP.subscribe();
    let d = open(&args.run)?;
    ensure!(
        !d.iceberg && d.bucket_count() == 1,
        "capabilities requires one S3 bucket"
    );
    let active = args
        .probe
        .then(|| isolated(&args.run, 1, d.seed))
        .transpose()?;
    let client = d.client_for(args.profile.as_deref()).await?;
    let mut rows = inspect(&client, &d.bucket).await;
    ensure!(!*STOP.borrow(), crate::scenario::Interrupted);
    if let Some(target) = active {
        let (dir, _lock) = init_run(
            args.run.parent().context("missing output directory")?,
            &target,
        )?;
        let result = probe(&client, &target).await;
        engine::clean(&client, &target, false)
            .await
            .with_context(|| format!("recover with s3anvil clean {}", dir.display()))?;
        rows.extend(result?);
    }
    for required in args.required {
        if !rows.iter().any(|row| {
            row["case"] == required && matches!(row["status"].as_str(), Some("pass" | "supported"))
        }) {
            rows.push(json!({"case":diagnostic::clean(format!("require {required}")),"status":"fail","error":"required capability unavailable"}));
        }
    }
    if let Some(path) = args.junit {
        gate::junit(&path, "capabilities", &rows)?;
    }
    println!("{}", json!({"bucket":d.bucket,"checks":rows}));
    ensure!(
        !rows.iter().any(|r| r["status"] == "fail"),
        "capability checks failed"
    );
    Ok(())
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "lowercase")]
enum Action {
    Put,
    Get,
    Head,
    Delete,
    Range,
    List,
    Copy,
}

#[derive(Clone, Copy, Serialize)]
struct Step {
    action: Action,
    key: u16,
    generation: u32,
    source: Option<u16>,
}

fn body(seed: u64, generation: u32) -> Vec<u8> {
    let mut rng = fastrand::Rng::with_seed(seed ^ u64::from(generation));
    let mut data = vec![0; rng.usize(1..=4096)];
    rng.fill(&mut data);
    data
}

type State = BTreeMap<u16, u32>;

fn history(args: &Model) -> Vec<Step> {
    let mut rng = fastrand::Rng::with_seed(args.seed);
    let mut state = State::new();
    let mut steps = Vec::new();
    for generation in 1..=args.steps {
        let key = rng.u16(0..args.keys);
        let mut source = None;
        let action = match rng.u8(0..10) {
            0..=2 => Action::Put,
            3 | 4 => Action::Get,
            5 => Action::Head,
            6 => Action::Delete,
            7 => Action::List,
            8 => Action::Range,
            _ => {
                let other = rng.u16(0..args.keys);
                if key != other && state.contains_key(&other) {
                    source = Some(other);
                    Action::Copy
                } else {
                    Action::Put
                }
            }
        };
        let step = Step {
            action,
            key,
            generation,
            source,
        };
        step.update(&mut state);
        steps.push(step);
    }
    steps
}

impl Step {
    fn update(&self, state: &mut State) {
        match self.action {
            Action::Put => {
                state.insert(self.key, self.generation);
            }
            Action::Delete => {
                state.remove(&self.key);
            }
            Action::Copy => {
                let src = self.source.unwrap();
                state.insert(self.key, state[&src]);
            }
            _ => {}
        }
    }

    async fn execute(&self, c: &Client, d: &Dataset, state: &State) -> Result<()> {
        let bucket = &d.bucket;
        let key = d.key(self.key.into());
        let expected = state.get(&self.key).map(|&g| body(d.seed, g));
        match self.action {
            Action::Put => {
                c.put_object()
                    .bucket(bucket)
                    .key(key)
                    .body(ByteStream::from(body(d.seed, self.generation)))
                    .send()
                    .await?;
            }
            Action::Delete => {
                c.delete_object().bucket(bucket).key(key).send().await?;
            }
            Action::Copy => {
                let source = d.key(self.source.context("copy source missing")?.into());
                c.copy_object()
                    .bucket(bucket)
                    .key(key)
                    .copy_source(format!("{bucket}/{source}"))
                    .send()
                    .await?;
            }
            Action::Head => {
                let reply = c.head_object().bucket(bucket).key(key).send().await;
                match expected {
                    Some(data) => ensure!(
                        reply?.content_length() == Some(data.len() as i64),
                        "wrong HEAD length"
                    ),
                    None => require_missing(reply)?,
                }
            }
            Action::Get | Action::Range => {
                let offset = if matches!(self.action, Action::Range) {
                    expected.as_ref().map(|b| b.len() / 2)
                } else {
                    None
                };
                let reply = c
                    .get_object()
                    .bucket(bucket)
                    .key(key)
                    .set_range(offset.map(|n| format!("bytes={n}-")))
                    .send()
                    .await;
                match expected {
                    Some(data) => {
                        let mut reply = reply?;
                        if let Some(start) = offset {
                            let range = format!("bytes {start}-{}/{}", data.len() - 1, data.len());
                            ensure!(
                                reply.content_range() == Some(range.as_str()),
                                "incorrect range response"
                            );
                        }
                        let mut remaining = &data[offset.unwrap_or_default()..];
                        while let Some(chunk) = reply.body.next().await {
                            remaining = remaining
                                .strip_prefix(chunk?.as_ref())
                                .context("payload mismatch")?;
                        }
                        ensure!(remaining.is_empty(), "truncated payload");
                    }
                    None => require_missing(reply)?,
                }
            }
            Action::List => {
                let reply = c
                    .list_objects_v2()
                    .bucket(bucket)
                    .prefix(d.prefix())
                    .max_keys(1000)
                    .send()
                    .await?;
                ensure!(
                    reply.is_truncated() != Some(true) && reply.contents().len() == state.len(),
                    "inventory count mismatch"
                );
                for (entry, (&key, &generation)) in reply.contents().iter().zip(state) {
                    ensure!(
                        entry.key() == Some(d.key(key.into()).as_str())
                            && entry.size() == Some(body(d.seed, generation).len() as i64),
                        "unexpected key or size in inventory"
                    );
                }
            }
        }
        Ok(())
    }
}

fn require_missing<T, E>(reply: std::result::Result<T, SdkError<E>>) -> Result<()> {
    ensure!(
        reply.is_err_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 404)),
        "expected HTTP 404 for absent key"
    );
    Ok(())
}

async fn exercise(
    c: &Client,
    d: &Dataset,
    steps: &[Step],
    observed: &mut Vec<crate::response::Response>,
) -> Result<()> {
    let mut state = State::new();
    for step in steps {
        ensure!(!*STOP.borrow(), crate::scenario::Interrupted);
        let (result, response) = crate::response::capture(step.execute(c, d, &state)).await;
        observed.push(response);
        result.with_context(|| format!("step {} key {}", step.generation, step.key))?;
        step.update(&mut state);
    }
    let mut final_check = Step {
        action: Action::List,
        key: 0,
        generation: 0,
        source: None,
    };
    final_check
        .execute(c, d, &state)
        .await
        .context("final inventory")?;
    final_check.action = Action::Get;
    for key in state.keys() {
        ensure!(!*STOP.borrow(), crate::scenario::Interrupted);
        final_check.key = *key;
        final_check
            .execute(c, d, &state)
            .await
            .with_context(|| format!("final GET key {key}"))?;
    }
    Ok(())
}

pub async fn model(args: Model, candidate: Option<(PathBuf, Option<String>)>) -> Result<()> {
    let _stop = STOP.subscribe();
    let mut targets = Vec::new();
    for (path, profile) in std::iter::once((&args.run, &args.profile))
        .chain(candidate.as_ref().map(|(p, name)| (p, name)))
    {
        let dataset = isolated(path, args.keys, args.seed)?;
        let client = crate::response::client(dataset.client_for(profile.as_deref()).await?);
        targets.push((path, dataset, client));
    }
    let steps = history(&args);
    let mut rows = Vec::new();
    let mut baseline = Vec::new();
    let mut difference = None;
    for (index, (path, d, c)) in targets.into_iter().enumerate() {
        ensure!(!*STOP.borrow(), crate::scenario::Interrupted);
        let (dir, _lock) = init_run(path.parent().context("missing output directory")?, &d)?;
        let evidence = dir.join("model");
        std::fs::create_dir(&evidence)?;
        save(&evidence.join("steps.json"), &steps)?;
        let mut observed = Vec::new();
        let outcome = exercise(&c, &d, &steps, &mut observed).await;
        let cleanup = engine::clean(&c, &d, false).await;
        save(&evidence.join("responses.json"), &observed)?;
        let statuses = observed.iter().map(|r| r.http_status).collect::<Vec<_>>();
        if index == 0 {
            baseline = statuses;
        } else if let Some(i) =
            (0..baseline.len().max(statuses.len())).find(|&i| baseline.get(i) != statuses.get(i))
        {
            difference = Some(
                json!({"step":steps[i],"baseline_http":baseline.get(i),"candidate_http":statuses.get(i)}),
            );
        }
        let mut row = json!({"case":if index==0{"baseline"}else{"candidate"},"status":if outcome.is_ok() && cleanup.is_ok(){"pass"}else{"fail"},"cleaned":cleanup.is_ok(),"run":d.id});
        if let Some(diff) = &difference {
            row["status"] = "fail".into();
            row["difference"] = diff.clone();
            row["error"] = "response histories differ".into();
        }
        if let Err(e) = outcome {
            row["error"] = diagnostic::clean(format!("{e:#}")).into();
        }
        if let Err(e) = cleanup {
            row["cleanup_error"] = diagnostic::clean(format!("{e:#}")).into();
        }
        save(&evidence.join("result.json"), &row)?;
        rows.push(row);
    }
    if let Some(path) = args.junit {
        gate::junit(&path, "model", &rows)?;
    }
    println!(
        "{}",
        json!({"seed":args.seed,"steps":steps.len(),"keys":args.keys,"targets":rows,"first_difference":difference})
    );
    ensure!(
        rows.iter().all(|row| row["status"] == "pass"),
        "model discrepancy or cleanup failure"
    );
    Ok(())
}
