use crate::{Op, report::EndpointCounts, serve};
use anyhow::{Context, Result};
use hyper::{Method, StatusCode};
use std::{
    collections::BTreeMap,
    convert::Infallible,
    fmt::Write,
    net::SocketAddr,
    sync::{Mutex, OnceLock},
};
use tokio::net::TcpListener;

pub const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";
pub type Totals = BTreeMap<(&'static str, Op), EndpointCounts>;
pub static LIVE: OnceLock<Mutex<Totals>> = OnceLock::new();

pub fn render(totals: &Totals, invalid: u64) -> String {
    let mut body =
        format!("# TYPE s3anvil_invalid_reports gauge\ns3anvil_invalid_reports {invalid}\n");
    for name in ["successful", "failed", "bytes"] {
        writeln!(body, "# TYPE s3anvil_{name} gauge").unwrap();
        for ((phase, op), counts) in totals {
            let op = serde_json::to_string(op).unwrap();
            let value = match name {
                "successful" => counts.successful,
                "failed" => counts.failed,
                _ => counts.bytes,
            };
            writeln!(body, r#"s3anvil_{name}{{phase="{phase}",op={op}}} {value}"#).unwrap();
        }
    }
    body
}

pub async fn monitor(address: SocketAddr, work: impl Future<Output = Result<()>>) -> Result<()> {
    let listener = TcpListener::bind(address)
        .await
        .context("bind Prometheus listener")?;
    let live = LIVE.get_or_init(Default::default);
    eprintln!("http://{}/metrics", listener.local_addr()?);
    let server = serve::listen(listener, "Prometheus", move |request| async move {
        let response = match (request.method(), request.uri().path()) {
            (&Method::GET, "/metrics") => {
                let rows = live.lock().unwrap().clone();
                serve::response(StatusCode::OK, CONTENT_TYPE, render(&rows, 0).into())
            }
            (&Method::GET, _) => {
                serve::response(StatusCode::NOT_FOUND, "text/plain", "Not found".into())
            }
            _ => serve::response(
                StatusCode::METHOD_NOT_ALLOWED,
                "text/plain",
                "Method not allowed".into(),
            ),
        };
        Ok::<_, Infallible>(response)
    });
    tokio::pin!(work);
    tokio::select! {
        result = &mut work => result,
        result = server => {
            if result.is_err() { crate::STOP.send_replace(true); }
            work.await?;
            result
        }
    }
}
