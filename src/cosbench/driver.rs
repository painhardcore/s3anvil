use super::{Settings, non_storage_elements, only_work, settings, workers};
use crate::{Dataset, STOP, scenario::Interrupted, wire::HttpTarget};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures_util::future::join_all;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Method, Request};
use roxmltree::Node;
use serde_json::{Value, json};
use std::{path::PathBuf, time::Duration};

struct Driver {
    target: HttpTarget,
    path: String,
}

impl Driver {
    fn new(address: &str) -> Result<Self> {
        let url = Dataset::validate_endpoint(address)?;
        ensure!(
            url.scheme() == "https"
                || matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")),
            "use HTTPS for a nonlocal COSBench driver"
        );
        let path = url.path().trim_end_matches('/');
        Ok(Self {
            target: HttpTarget::from_url(&url)?,
            path: if path.is_empty() { "/driver" } else { path }.to_owned(),
        })
    }

    async fn command(&self, name: &str, body: &str) -> Result<Value> {
        let request = Request::builder()
            .method(Method::POST)
            .uri(format!("{}/i/{name}.command", self.path))
            .header("host", &self.target.host)
            .header(
                "content-type",
                if name == "submit" {
                    "application/xml"
                } else {
                    "text/plain"
                },
            )
            .body(Full::new(Bytes::copy_from_slice(body.as_bytes())))?;
        tokio::time::timeout(Duration::from_secs(30), async {
            let response = self.target.send(&mut None, request).await?;
            ensure!(
                response.status().is_success(),
                "driver {name} returned {}",
                response.status()
            );
            let bytes = Limited::new(response.into_body(), 16 << 20)
                .collect()
                .await
                .map_err(|_| anyhow::anyhow!("invalid or oversized driver response"))?
                .to_bytes();
            let reply: Value = serde_json::from_slice(&bytes).context("invalid driver JSON")?;
            ensure!(
                reply["succ"] == true,
                "driver {name} failed with code {}",
                reply["code"].as_i64().unwrap_or_default()
            );
            Ok(reply)
        })
        .await
        .with_context(|| format!("driver {name} timed out"))?
    }
}

fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('"', "&quot;")
        .replace('>', "&gt;")
}

fn encode(config: &Settings<'_>) -> String {
    let mut fields = config
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>();
    fields.sort();
    escape(&fields.join(";"))
}

struct Mission<'a> {
    driver: &'a Driver,
    xml: String,
    id: Option<String>,
    interval: Duration,
    snapshots: Vec<Value>,
}

fn number(work: Node<'_, '_>, name: &str, default: u32) -> Result<u32> {
    let n = work
        .attribute(name)
        .map(str::parse)
        .transpose()?
        .unwrap_or(default);
    ensure!(n <= i32::MAX as u32, "invalid COSBench {name}");
    Ok(n)
}

fn operation(
    kind: &str,
    config: Settings<'_>,
    ratio: u32,
    division: &str,
    id: &str,
) -> Result<String> {
    ensure!(
        matches!(
            kind,
            "init" | "prepare" | "cleanup" | "dispose" | "read" | "write" | "delete" | "list"
        ),
        "unsupported S3 driver operation"
    );
    ensure!(
        config.contains_key("containers"),
        "missing COSBench containers"
    );
    let config = encode(&config);
    Ok(format!(
        r#"<operation type="{kind}" ratio="{ratio}" division="{}" id="{}" config="{config}"/>"#,
        escape(division),
        escape(id)
    ))
}

fn stage<'a>(
    node: Node<'_, '_>,
    drivers: &'a [Driver],
    prefix: &str,
    storage: &str,
) -> Result<Vec<Mission<'a>>> {
    let mut missions = Vec::new();
    for work in non_storage_elements(node) {
        ensure!(work.has_tag_name("work"), "invalid driver work");
        let total = workers(work)?;
        crate::engine::validate_concurrency(total)?;
        let kind = work.attribute("type").unwrap_or("normal");
        let name = escape(work.attribute("name").unwrap_or(kind));
        let interval = number(work, "interval", 5)?;
        ensure!(interval > 0, "driver interval must be positive");
        let mut config = settings(work)?;
        config.insert("cprefix", prefix);
        let mut operations = String::new();
        let (division, runtime, ops, bytes) = if kind == "normal" {
            let division = work.attribute("division").unwrap_or("none");
            let mut sum = 0u32;
            for op in non_storage_elements(work) {
                ensure!(op.has_tag_name("operation"), "invalid operation");
                let mut values = config.clone();
                values.extend(settings(op)?);
                values.insert("cprefix", prefix);
                let ratio = number(op, "ratio", 100)?;
                sum = sum.checked_add(ratio).context("operation ratio overflow")?;
                let op_type = op.attribute("type").context("missing operation type")?;
                ensure!(
                    matches!(op_type, "read" | "write" | "list" | "delete"),
                    "invalid measurement operation"
                );
                operations += &operation(
                    op_type,
                    values,
                    ratio,
                    op.attribute("division").unwrap_or(division),
                    op.attribute("id").unwrap_or(""),
                )?;
            }
            ensure!(sum == 100, "driver operation ratios must sum to 100");
            let runtime = number(work, "runtime", 0)?;
            let ops = number(work, "totalOps", 0)?;
            let bytes = work.attribute("totalBytes").unwrap_or("0").parse::<u64>()?;
            ensure!(
                bytes <= i64::MAX as u64
                    && (runtime > 0 || ops as usize >= total || bytes >= total as u64),
                "driver work needs a positive per-worker limit or runtime"
            );
            (division, runtime, ops, bytes)
        } else {
            let mut values = config.clone();
            let division = match kind {
                "init" | "dispose" => {
                    values.insert("objects", "r(0,0)");
                    values.insert("sizes", "c(0)B");
                    "container"
                }
                "prepare" => {
                    values.entry("createContainer").or_insert("false");
                    "object"
                }
                "cleanup" => {
                    values.entry("deleteContainer").or_insert("false");
                    "object"
                }
                _ => anyhow::bail!("unsupported driver work type"),
            };
            operations = operation(kind, values, 100, division, "")?;
            (division, 0, total as u32, 0)
        };
        let rampup = number(work, "rampup", 0)?;
        let rampdown = number(work, "rampdown", 0)?;
        let config = encode(&config);
        let division = escape(division);
        let mut offset = 0;
        for (i, driver) in drivers.iter().take(total).enumerate() {
            let count = total / drivers.len() + usize::from(i < total % drivers.len());
            let xml = format!(
                r#"<mission name="{name}" workers="{count}" offset="{offset}" totalWorkers="{total}" interval="{interval}" division="{division}" runtime="{runtime}" rampup="{rampup}" rampdown="{rampdown}" totalOps="{ops}" totalBytes="{bytes}" config="{config}"><auth type="none" config=""/><storage type="s3" config="{storage}"/>{operations}</mission>"#
            );
            missions.push(Mission {
                driver,
                xml,
                id: None,
                interval: Duration::from_secs(u64::from(interval)),
                snapshots: Vec::new(),
            });
            offset += count;
        }
    }
    ensure!(!missions.is_empty(), "empty driver stage");
    Ok(missions)
}

fn metrics(reply: &Value) -> Result<Vec<Value>> {
    let mut rows = Vec::new();
    for metric in reply["report"]
        .as_array()
        .context("missing driver report")?
    {
        let mut row = json!({});
        for name in [
            "sampleCount",
            "totalSampleCount",
            "byteCount",
            "workerCount",
            "avgResTime",
            "avgXferTime",
            "throughput",
            "bandwidth",
            "ratio",
        ] {
            if metric[name].is_number() {
                row[name] = metric[name].clone();
            }
        }
        for name in ["opType", "sampleType", "opId", "name"] {
            if let Some(value) = metric[name].as_str() {
                row[name] = crate::diagnostic::clean(value.to_owned()).into();
            }
        }
        rows.push(row);
    }
    Ok(rows)
}

impl Mission<'_> {
    async fn issue(&mut self, command: &str) -> Result<()> {
        let content = if command == "submit" {
            &self.xml
        } else {
            self.id.as_ref().context("unsubmitted mission")?
        };
        let response = self.driver.command(command, content).await?;
        if command == "submit" {
            let id = response["id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .context("missing driver mission ID")?;
            self.id = Some(id.to_owned());
        }
        Ok(())
    }

    async fn monitor(&mut self) -> Result<()> {
        let id = self.id.as_deref().context("missing mission")?;
        loop {
            let reply = self.driver.command("query", id).await?;
            let running = reply["running"].as_bool().context("missing driver state")?;
            let version = reply["version"].as_i64();
            if version.is_none()
                || self
                    .snapshots
                    .last()
                    .is_none_or(|s| s["version"] != version.unwrap())
            {
                self.snapshots
                    .push(json!({"version":version,"metrics":metrics(&reply)?}));
            }
            if !running {
                break;
            }
            tokio::time::sleep(self.interval).await;
        }
        let reply = self.driver.command("close", id).await?;
        self.id = None;
        self.snapshots
            .push(json!({"final":true,"metrics":metrics(&reply)?}));
        ensure!(
            reply["state"] == "ACCOMPLISHED",
            "COSBench mission unsuccessful"
        );
        Ok(())
    }
}

async fn execute(missions: &mut [Mission<'_>], cleanup: bool) -> Result<()> {
    for command in ["submit", "login", "launch"] {
        ensure!(cleanup || !*STOP.borrow(), Interrupted);
        let results = join_all(missions.iter_mut().map(|m| m.issue(command))).await;
        for result in results {
            result?;
        }
    }
    let mut stop = STOP.subscribe();
    let monitor = futures_util::future::try_join_all(missions.iter_mut().map(Mission::monitor));
    tokio::select! {
        result = monitor => {result?; Ok(())},
        _ = stop.wait_for(|signal|*signal), if !cleanup => Err(Interrupted.into())
    }
}

pub(super) async fn run(
    addresses: &[String],
    stages: &[Node<'_, '_>],
    pauses: &[u64],
    mut storage: Settings<'_>,
    endpoint: String,
    output: PathBuf,
) -> Result<()> {
    let _stop = STOP.subscribe();
    let drivers = addresses
        .iter()
        .map(|address| Driver::new(address))
        .collect::<Result<Vec<_>>>()?;
    Dataset::validate_endpoint(&endpoint)?;
    ensure!(!endpoint.contains(';'), "invalid storage endpoint");
    storage.insert("endpoint", &endpoint);
    let id = uuid::Uuid::new_v4().to_string();
    let prefix = format!("s3anvil-{id}-");
    let directory = output.join(&id);
    let storage = encode(&storage);
    let teardown = stages.len() - 2;
    for (i, kind) in [
        (0, "init"),
        (1, "prepare"),
        (teardown, "cleanup"),
        (teardown + 1, "dispose"),
    ] {
        ensure!(
            only_work(stages[i])?.attribute("type") == Some(kind),
            "expected COSBench {kind} stage"
        );
    }
    let mut plan = stages
        .iter()
        .map(|node| stage(*node, &drivers, &prefix, &storage))
        .collect::<Result<Vec<_>>>()?;
    std::fs::create_dir_all(&output)?;
    std::fs::create_dir(&directory)?;
    println!("{}", directory.display());
    let mut failures = Vec::new();
    for (index, missions) in plan.iter_mut().enumerate() {
        if index < teardown && !failures.is_empty() {
            continue;
        }
        if pauses[index] > 0 && failures.is_empty() {
            let mut stop = STOP.subscribe();
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(pauses[index])) => {}
                _ = stop.wait_for(|signal| *signal) => {}
            }
        }
        if let Err(error) = execute(missions, index >= teardown).await {
            failures.push(error);
            for m in missions.iter_mut() {
                if let Some(id) = &m.id {
                    match m
                        .driver
                        .command("abort", id)
                        .await
                        .and_then(|r| metrics(&r))
                    {
                        Ok(rows) => m.snapshots.push(json!({"aborted":true,"metrics":rows})),
                        Err(error) => failures.push(error),
                    }
                }
            }
        }
        let report = json!({"stage":index+1,"bucket_prefix":prefix,"missions":missions.iter().map(|m|&m.snapshots).collect::<Vec<_>>()});
        if let Err(error) = crate::save(
            &directory.join(format!("driver-{}.json", index + 1)),
            &report,
        ) {
            failures.push(error);
        }
        println!("{report}");
    }
    if failures.len() == 1 {
        return Err(failures.remove(0));
    }
    ensure!(failures.is_empty(), "driver errors: {failures:?}");
    Ok(())
}
