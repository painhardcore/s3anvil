use crate::{
    Dataset, Op, read,
    report::{EndpointCounts, ResultFile},
    wire::{HttpConnection, HttpTarget},
};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Request, header};
use std::{
    env, fs,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use tokio::{sync::oneshot, task::JoinHandle, time::MissedTickBehavior};
use uuid::Uuid;

pub async fn export(
    path: &Path,
    endpoint: Option<String>,
    org: Option<String>,
    bucket: Option<String>,
) -> Result<()> {
    let report: ResultFile = read(path)?;
    let timestamp = fs::metadata(path)?
        .modified()?
        .duration_since(UNIX_EPOCH)?
        .as_nanos();
    let line = report.influx_line(timestamp)?;
    let Some(endpoint) = endpoint else {
        print!("{line}");
        return Ok(());
    };
    Writer::new(
        &endpoint,
        org.as_deref().context("missing InfluxDB organization")?,
        bucket.as_deref().context("missing InfluxDB bucket")?,
    )?
    .write(&mut None, line, Duration::from_secs(30))
    .await
}

pub struct Writer {
    http: HttpTarget,
    path: String,
    authorization: header::HeaderValue,
}

impl Writer {
    fn new(endpoint: &str, org: &str, bucket: &str) -> Result<Self> {
        ensure!(
            !org.is_empty() && !bucket.is_empty(),
            "InfluxDB organization and bucket must be nonempty"
        );
        let token = env::var("INFLUX_TOKEN").context("INFLUX_TOKEN is required to send points")?;
        ensure!(!token.is_empty(), "INFLUX_TOKEN is empty");
        let mut authorization = header::HeaderValue::from_str(&format!("Token {token}"))?;
        authorization.set_sensitive(true);
        let mut url = Dataset::validate_endpoint(endpoint)?;
        let http = HttpTarget::from_url(&url)?;
        let route = format!("{}/api/v2/write", url.path().trim_end_matches('/'));
        url.set_path(&route);
        url.query_pairs_mut()
            .append_pair("org", org)
            .append_pair("bucket", bucket)
            .append_pair("precision", "ns");
        let path = url[url::Position::BeforePath..].to_owned();
        Ok(Self {
            http,
            path,
            authorization,
        })
    }

    pub fn from_env() -> Result<Self> {
        Self::new(
            &env::var("INFLUX_ENDPOINT").context("missing INFLUX_ENDPOINT")?,
            &env::var("INFLUX_ORG").context("missing INFLUX_ORG")?,
            &env::var("INFLUX_BUCKET").context("missing INFLUX_BUCKET")?,
        )
    }

    async fn write(
        &self,
        connection: &mut HttpConnection,
        line: String,
        timeout: Duration,
    ) -> Result<()> {
        let request = Request::post(&self.path)
            .header(header::HOST, &self.http.host)
            .header(header::AUTHORIZATION, self.authorization.clone())
            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(Full::new(Bytes::from(line)))?;
        tokio::time::timeout(timeout, async {
            let response = self.http.send(connection, request).await?;
            let status = response.status();
            Limited::new(response.into_body(), 64 * 1024)
                .collect()
                .await
                .map_err(|error| anyhow::anyhow!("read InfluxDB response: {error}"))?;
            ensure!(status.is_success(), "InfluxDB write returned {status}");
            Ok(())
        })
        .await
        .context("InfluxDB write timed out")?
    }

    pub fn start(
        self,
        dataset: &Dataset,
        op: Op,
        phase: Uuid,
        shard: u64,
        start: Instant,
    ) -> Result<Live> {
        let op = serde_json::to_value(op)?;
        let op = tag(op.as_str().context("missing operation name")?)?;
        let dataset = tag(&dataset.id)?;
        let series =
            format!("s3anvil_interval,dataset={dataset},op={op},phase={phase},shard={shard}");
        let counters = Arc::new(Counters::default());
        let samples = Arc::clone(&counters);
        let (stop, mut end) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut connection = None;
            let mut tick = tokio::time::interval_at(
                (start + Duration::from_secs(1)).into(),
                Duration::from_secs(1),
            );
            tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
            let mut previous = start;
            let mut failed_samples = 0;
            let mut first_error = None;
            loop {
                let (now, done) = tokio::select! {
                    biased;
                    result = &mut end => {
                        let Ok(finish) = result else { return };
                        (finish, true)
                    }
                    _ = tick.tick() => (Instant::now(), false),
                };
                let counts = std::mem::take(&mut *samples.0.lock().unwrap());
                let elapsed = now.saturating_duration_since(previous).as_secs_f64();
                previous = now;
                if !done || counts.successful != 0 || counts.failed != 0 {
                    let result = async {
                        let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
                        let rate = counts.successful as f64 / elapsed.max(f64::EPSILON);
                        let line = format!(
                            "{series} successful={}u,failed={}u,bytes={}u,ops_s={rate},interval_s={elapsed} {timestamp}\n",
                            counts.successful, counts.failed, counts.bytes
                        );
                        self.write(&mut connection, line, Duration::from_secs(2)).await
                    }.await;
                    if let Err(error) = result {
                        failed_samples += 1;
                        first_error.get_or_insert(error);
                    }
                }
                if done {
                    if let Some(error) = first_error {
                        eprintln!(
                            "InfluxDB dropped {failed_samples} samples on shard {shard}: {error:#}"
                        );
                    }
                    return;
                }
            }
        });
        Ok(Live {
            counters,
            stop,
            task,
        })
    }
}

#[derive(Default)]
pub struct Counters(Mutex<EndpointCounts>);

impl Counters {
    pub fn record(&self, response: &Result<u64>) {
        self.0.lock().unwrap().record(response);
    }
}

pub struct Live {
    pub counters: Arc<Counters>,
    stop: oneshot::Sender<Instant>,
    task: JoinHandle<()>,
}

impl Live {
    pub async fn finish(self, end: Instant) {
        let _ = self.stop.send(end);
        if let Err(error) = self.task.await {
            eprintln!("InfluxDB telemetry task: {error}");
        }
    }
}

pub fn tag(value: &str) -> Result<String> {
    ensure!(
        !value.contains(['\n', '\r']),
        "unexpected newline in InfluxDB tag"
    );
    let mut tag = String::new();
    for ch in value.chars() {
        if matches!(ch, ' ' | ',' | '=' | '\\') {
            tag.push('\\');
        }
        tag.push(ch);
    }
    Ok(tag)
}
