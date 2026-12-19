use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Method, Request, Response, StatusCode, body::Incoming, header};
use nix::{
    errno::Errno,
    sys::signal::{Signal, kill},
    unistd::Pid,
};
use std::{
    collections::VecDeque,
    convert::Infallible,
    net::SocketAddr,
    os::unix::process::ExitStatusExt,
    path::PathBuf,
    process::{ExitStatus, Stdio},
    sync::{Arc, Mutex},
};
use tokio::{
    io::AsyncWriteExt,
    net::TcpListener,
    process::{Child, Command},
    sync::{Semaphore, oneshot},
};

const MAX_UPLOAD: usize = 1024 * 1024;
const HISTORY: usize = 64;

#[derive(clap::Args)]
pub struct Args {
    #[arg(long, default_value = "127.0.0.1:19088")]
    listen: SocketAddr,
    #[arg(long)]
    endpoint: String,
    #[arg(long, default_value = "us-east-1")]
    region: String,
    #[arg(long, default_value = ".s3anvil")]
    output: PathBuf,
    #[arg(long = "agent")]
    agents: Vec<String>,
    #[arg(
        long = "driver",
        conflicts_with = "agents",
        help = "Use a trusted Java driver for submitted XML missions"
    )]
    drivers: Vec<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Processing,
    Cancelling,
    Finished,
    Cancelled,
    Failed,
}

impl State {
    fn label(self) -> &'static str {
        match self {
            Self::Processing | Self::Cancelling => "PROCESSING",
            Self::Finished => "FINISHED",
            Self::Cancelled => "CANCELLED",
            Self::Failed => "FAILED",
        }
    }

    fn active(self) -> bool {
        matches!(self, Self::Processing | Self::Cancelling)
    }
}

struct Workload {
    id: u64,
    submitted: DateTime<Utc>,
    state: State,
    cancel: Option<oneshot::Sender<()>>,
}

impl Workload {
    fn row(&self) -> String {
        format!(
            "w{}\t{}\t{}",
            self.id,
            self.submitted.to_rfc3339(),
            self.state.label()
        )
    }

    fn cancel(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            let _ = cancel.send(());
            self.state = State::Cancelling;
        }
    }
}

struct Controller {
    executable: PathBuf,
    args: Args,
    capacity: Arc<Semaphore>,
    workloads: Mutex<VecDeque<Workload>>,
}

impl Controller {
    fn submit(self: &Arc<Self>, config: Bytes) -> Result<String, StatusCode> {
        let permit = self
            .capacity
            .clone()
            .try_acquire_owned()
            .map_err(|_| StatusCode::CONFLICT)?;
        let mut command = Command::new(&self.executable);
        command
            .args([
                "run-cosbench",
                "-",
                "--endpoint",
                &self.args.endpoint,
                "--region",
                &self.args.region,
            ])
            .arg("--output")
            .arg(&self.args.output)
            .stdin(Stdio::piped())
            .process_group(0)
            .kill_on_drop(true);
        for agent in &self.args.agents {
            command.args(["--agent", agent]);
        }
        for driver in &self.args.drivers {
            command.args(["--driver", driver]);
        }
        let child = command.spawn().map_err(|error| {
            eprintln!("start COSBench workload: {error}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
        let (cancel, cancelled) = oneshot::channel();
        let mut workloads = self.workloads.lock().unwrap();
        let id = workloads.back().map_or(1, |last| last.id + 1);
        if workloads.len() == HISTORY {
            workloads.pop_front();
        }
        workloads.push_back(Workload {
            id,
            submitted: Utc::now(),
            state: State::Processing,
            cancel: Some(cancel),
        });
        let controller = Arc::clone(self);
        tokio::spawn(async move {
            let outcome = execute(child, config, cancelled).await;
            let mut workloads = controller.workloads.lock().unwrap();
            let workload = workloads.back_mut().expect("active workload is retained");
            workload.state = match outcome {
                Ok((status, true))
                    if status.success()
                        || status.code() == Some(130)
                        || status.signal() == Some(Signal::SIGINT as i32) =>
                {
                    State::Cancelled
                }
                Ok((status, false)) if status.success() => State::Finished,
                Ok((status, _)) => {
                    eprintln!("COSBench workload w{id}: {status}");
                    State::Failed
                }
                Err(error) => {
                    eprintln!("COSBench workload w{id}: {error:#}");
                    State::Failed
                }
            };
            workload.cancel = None;
            drop(permit);
        });
        Ok(format!("Accepted with ID: w{id}"))
    }

    fn info(&self) -> String {
        let workloads = self.workloads.lock().unwrap();
        let mut output = String::from("Drivers:\n");
        for agent in self.args.agents.iter().chain(&self.args.drivers) {
            output.push_str(&format!("{agent}\t{agent}\n"));
        }
        output.push_str(&format!(
            "Total: {} drivers\n\nActive Workloads:\n",
            self.args.agents.len() + self.args.drivers.len()
        ));
        let mut count = 0;
        for workload in workloads.iter().filter(|workload| workload.state.active()) {
            output.push_str(&format!("{}\tNone\n", workload.row()));
            count += 1;
        }
        output.push_str(&format!("Total: {count} active workloads\n"));
        output
    }

    fn status(&self, form: &[u8], cancel: bool) -> Result<String, StatusCode> {
        let id = url::form_urlencoded::parse(form)
            .find(|(name, _)| name == "id")
            .and_then(|(_, id)| id.strip_prefix('w')?.parse::<u64>().ok())
            .ok_or(StatusCode::BAD_REQUEST)?;
        let mut workloads = self.workloads.lock().unwrap();
        let workload = workloads
            .iter_mut()
            .find(|workload| workload.id == id)
            .ok_or(StatusCode::NOT_FOUND)?;
        if cancel {
            workload.cancel();
        }
        Ok(format!("{}\n", workload.row()))
    }
}

async fn execute(
    mut child: Child,
    config: Bytes,
    mut cancelled: oneshot::Receiver<()>,
) -> Result<(ExitStatus, bool)> {
    let mut input = child.stdin.take().context("missing workload input")?;
    input
        .write_all(&config)
        .await
        .context("send workload XML")?;
    drop(input);
    let pid = Pid::from_raw(i32::try_from(
        child.id().context("missing workload process ID")?,
    )?);
    tokio::select! {
        biased;
        status = child.wait() => Ok((status?, false)),
        Ok(()) = &mut cancelled => {
            if let Err(error) = kill(pid, Signal::SIGINT)
                && error != Errno::ESRCH
            {
                return Err(error).context("interrupt workload");
            }
            Ok((child.wait().await?, true))
        }
    }
}

pub async fn run(args: Args) -> Result<()> {
    ensure!(
        args.listen.ip().is_loopback(),
        "COSBench control must listen on loopback"
    );
    crate::Dataset::validate_endpoint(&args.endpoint)?;
    for driver in &args.drivers {
        crate::Dataset::validate_endpoint(driver)?;
    }
    ensure!(
        !args
            .agents
            .iter()
            .any(|agent| crate::diagnostic::sensitive(agent)),
        "agent names must not contain credentials"
    );
    let controller = Arc::new(Controller {
        executable: std::env::current_exe()?,
        args,
        capacity: Arc::new(Semaphore::new(1)),
        workloads: Mutex::new(VecDeque::new()),
    });
    let listener = TcpListener::bind(controller.args.listen)
        .await
        .context("bind COSBench control")?;
    let active = Arc::clone(&controller);
    println!("http://{}", listener.local_addr()?);
    let result = crate::serve::listen(listener, "COSBench control", move |request| {
        respond(active.clone(), request)
    })
    .await;
    if let Some(workload) = controller.workloads.lock().unwrap().back_mut() {
        workload.cancel();
    }
    let _idle = controller.capacity.acquire().await?;
    result
}

async fn respond(
    controller: Arc<Controller>,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let response = route(&controller, request).await;
    let (status, body) = match response {
        Ok(body) => (StatusCode::OK, body),
        Err(status) => (
            status,
            status.canonical_reason().unwrap_or("Error").to_owned(),
        ),
    };
    Ok(crate::serve::response(
        status,
        "text/plain; charset=utf-8",
        Bytes::from(body),
    ))
}

async fn route(
    controller: &Arc<Controller>,
    request: Request<Incoming>,
) -> Result<String, StatusCode> {
    let headers = request.headers();
    let loopback = headers
        .get(header::HOST)
        .and_then(|host| host.to_str().ok())
        .and_then(|host| host.parse::<hyper::http::uri::Authority>().ok())
        .is_some_and(|host| {
            host.host().eq_ignore_ascii_case("localhost")
                || host
                    .host()
                    .trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        });
    if !loopback || headers.contains_key(header::ORIGIN) || headers.contains_key("sec-fetch-site") {
        return Err(StatusCode::FORBIDDEN);
    }
    match (request.method(), request.uri().path()) {
        (&Method::GET, "/controller/cli/index.action") => Ok(controller.info()),
        (&Method::GET, "/controller/cli/workload.action") => {
            controller.status(request.uri().query().unwrap_or_default().as_bytes(), false)
        }
        (&Method::POST, "/controller/cli/cancel.action") => {
            controller.status(&body(request.into_body(), 1024).await?, true)
        }
        (&Method::POST, "/controller/cli/submit.action") => {
            let boundary = headers
                .get(header::CONTENT_TYPE)
                .and_then(|header| header.to_str().ok())
                .and_then(|value| multer::parse_boundary(value).ok())
                .ok_or(StatusCode::BAD_REQUEST)?;
            let data = body(request.into_body(), MAX_UPLOAD).await?;
            let stream = futures_util::stream::once(async { Ok::<_, Infallible>(data) });
            let mut upload = multer::Multipart::new(stream, boundary);
            let field = upload
                .next_field()
                .await
                .map_err(|_| StatusCode::BAD_REQUEST)?
                .filter(|field| field.name() == Some("config"))
                .ok_or(StatusCode::BAD_REQUEST)?;
            let config = field.bytes().await.map_err(|_| StatusCode::BAD_REQUEST)?;
            if upload
                .next_field()
                .await
                .map_err(|_| StatusCode::BAD_REQUEST)?
                .is_some()
            {
                return Err(StatusCode::BAD_REQUEST);
            }
            let xml = std::str::from_utf8(&config).map_err(|_| StatusCode::BAD_REQUEST)?;
            let doc = roxmltree::Document::parse(xml).map_err(|_| StatusCode::BAD_REQUEST)?;
            if !doc.root_element().has_tag_name("workload") {
                return Err(StatusCode::BAD_REQUEST);
            }
            controller.submit(config)
        }
        _ => Err(StatusCode::NOT_FOUND),
    }
}

async fn body(body: Incoming, limit: usize) -> Result<Bytes, StatusCode> {
    Limited::new(body, limit)
        .collect()
        .await
        .map(|body| body.to_bytes())
        .map_err(|error| {
            if error.is::<http_body_util::LengthLimitError>() {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            }
        })
}
