use crate::{STOP, open, read, report::ResultFile};
use anyhow::{Context, Result};
use bytes::Bytes;
use http_body_util::Full;
use hyper::{
    Method, Request, Response, StatusCode, body::Incoming, header, server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde::Serialize;
use serde_json::Value;
use std::{
    convert::Infallible,
    fs,
    io::ErrorKind,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::{net::TcpListener, task::JoinSet};

pub async fn run(run: PathBuf, address: SocketAddr) -> Result<()> {
    open(&run)?;
    let run = Arc::new(run);
    let listener = TcpListener::bind(address)
        .await
        .context("bind report server")?;
    println!("http://{}", listener.local_addr()?);
    listen(listener, "report", move |request| {
        respond(run.clone(), request)
    })
    .await
}

pub async fn listen<F, R>(listener: TcpListener, label: &'static str, respond: F) -> Result<()>
where
    F: Fn(Request<Incoming>) -> R + Clone + Send + 'static,
    R: Future<Output = Result<Response<Full<Bytes>>, Infallible>> + Send + 'static,
{
    let mut stop = STOP.subscribe();
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            _ = stop.wait_for(|stopped| *stopped) => break,
            _ = connections.join_next(), if !connections.is_empty() => {}
            accepted = listener.accept(), if connections.len() < 32 => {
                let (stream, _) = accepted?;
                let respond = respond.clone();
                connections.spawn(async move {
                    let service = service_fn(respond);
                    let connection = http1::Builder::new().keep_alive(false).serve_connection(TokioIo::new(stream), service);
                    if let Ok(Err(error)) = tokio::time::timeout(Duration::from_secs(10), connection).await {
                        eprintln!("{label} connection: {error}");
                    }
                });
            }
        }
    }
    connections.shutdown().await;
    Ok(())
}

async fn respond(
    run: Arc<PathBuf>,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let (status, content_type, body) = match (request.method(), request.uri().path()) {
        (&Method::GET, "/") => (
            StatusCode::OK,
            "text/html; charset=utf-8",
            Bytes::from_static(include_bytes!("report.html")),
        ),
        (&Method::GET, "/results.json" | "/metrics") => {
            let metrics = request.uri().path() == "/metrics";
            let content_type = if metrics {
                crate::metrics::CONTENT_TYPE
            } else {
                "application/json"
            };
            match tokio::task::spawn_blocking(move || results(&run, metrics)).await {
                Ok(Ok(body)) => (StatusCode::OK, content_type, body),
                Err(error) => {
                    eprintln!("load reports: {error}");
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "text/plain",
                        Bytes::from_static(b"Could not load reports"),
                    )
                }
                Ok(Err(error)) => {
                    eprintln!("load reports: {error:#}");
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "text/plain",
                        Bytes::from_static(b"Could not load reports"),
                    )
                }
            }
        }
        (&Method::GET, _) => (
            StatusCode::NOT_FOUND,
            "text/plain",
            Bytes::from_static(b"Not found"),
        ),
        _ => (
            StatusCode::METHOD_NOT_ALLOWED,
            "text/plain",
            Bytes::from_static(b"Method not allowed"),
        ),
    };
    Ok(response(status, content_type, body))
}

pub fn response(
    status: StatusCode,
    content_type: &'static str,
    body: Bytes,
) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CACHE_CONTROL, "no-store")
        .header("x-content-type-options", "nosniff")
        .body(Full::new(body))
        .expect("static response headers")
}

#[derive(Serialize)]
struct Record {
    file: String,
    phase: &'static str,
    summary: Option<Value>,
    error: Option<String>,
}

fn results(run: &Path, metrics: bool) -> Result<Bytes> {
    let mut rows = Vec::new();
    for (directory, phase) in [
        ("", "Measured"),
        ("warmup", "Warm-up"),
        ("prepare", "Preparation"),
    ] {
        let path = run.join(directory);
        if !directory.is_empty() {
            match fs::symlink_metadata(&path) {
                Ok(meta) if !meta.is_dir() => continue,
                Err(error) if error.kind() == ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(error).with_context(|| format!("inspect {}", path.display()));
                }
                Ok(_) => {}
            }
        }
        collect_records(run, &path, phase, &["stage-", "group-"], &mut rows)?;
    }
    if metrics {
        let mut totals = crate::metrics::Totals::new();
        let mut invalid = 0;
        for (_, row) in rows {
            if let Some(summary) = row.summary {
                let op = serde_json::from_value(summary["op"].clone())?;
                totals
                    .entry((row.phase, op))
                    .or_default()
                    .add(serde_json::from_value(summary)?)?;
            } else {
                invalid += 1;
            }
        }
        return Ok(crate::metrics::render(&totals, invalid).into());
    }
    rows.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.file.cmp(&b.1.file)));
    let rows: Vec<_> = rows.into_iter().map(|(_, record)| record).collect();
    Ok(serde_json::to_vec(&rows)?.into())
}

fn collect_records(
    run: &Path,
    directory: &Path,
    phase: &'static str,
    subdirectories: &[&str],
    rows: &mut Vec<(SystemTime, Record)>,
) -> Result<()> {
    for file in fs::read_dir(directory).with_context(|| format!("list {}", directory.display()))? {
        let file = file?;
        let path = file.path();
        let kind = file.file_type()?;
        if kind.is_dir()
            && let Some((prefix, remaining)) = subdirectories.split_first()
            && file.file_name().to_str().is_some_and(|name| {
                name.strip_prefix(prefix)
                    .is_some_and(|index| index.parse::<usize>().is_ok())
            })
        {
            collect_records(run, &path, phase, remaining, rows)?;
            continue;
        }
        if !kind.is_file()
            || path.extension().and_then(|ext| ext.to_str()) != Some("json")
            || file.file_name() == "manifest.json"
        {
            continue;
        }
        let name = path.strip_prefix(run)?.to_string_lossy().into_owned();
        let (summary, error) = match read::<ResultFile>(&path).and_then(|report| report.summary()) {
            Ok(summary) => (Some(summary), None),
            Err(error) => (None, Some(crate::diagnostic::clean(format!("{error:#}")))),
        };
        let modified = file
            .metadata()?
            .modified()
            .unwrap_or(SystemTime::UNIX_EPOCH);
        rows.push((
            modified,
            Record {
                file: crate::diagnostic::clean(name),
                phase,
                summary,
                error,
            },
        ));
    }
    Ok(())
}
