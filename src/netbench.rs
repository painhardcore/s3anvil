use anyhow::{Context, Result, ensure};
use futures_util::future::try_join_all;
use std::{
    net::SocketAddr,
    time::{Duration, Instant},
};
use tokio::{
    io::{self, AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

#[derive(Clone, Copy, clap::ValueEnum, serde::Serialize)]
#[serde(rename_all = "lowercase")]
enum Role {
    Send,
    Receive,
}

#[derive(clap::Args)]
pub struct Args {
    #[arg(value_enum)]
    role: Role,
    /// Peer address for send or local bind address for receive. Port 0 chooses a free listener port.
    address: SocketAddr,
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u16).range(1..=256))]
    connections: u16,
    /// Payload bytes per connection. Both peers must use the same settings.
    #[arg(long, default_value_t = 67108864, value_parser = clap::value_parser!(u64).range(1..))]
    bytes: u64,
    /// Deadline includes connection setup.
    #[arg(long, default_value_t = 60, value_parser = clap::value_parser!(u32).range(1..))]
    timeout_s: u32,
}

pub async fn run(args: Args) -> Result<()> {
    let total = args
        .bytes
        .checked_mul(u64::from(args.connections))
        .context("total byte count overflow")?;
    tokio::time::timeout(
        Duration::from_secs(args.timeout_s.into()),
        transfer(args, total),
    )
    .await
    .context("TCP calibration timed out")?
}

async fn transfer(args: Args, total: u64) -> Result<()> {
    let listener = if matches!(args.role, Role::Receive) {
        let listener = TcpListener::bind(args.address)
            .await
            .context("bind calibration listener")?;
        println!(
            "{}",
            serde_json::json!({"listening": listener.local_addr()?})
        );
        Some(listener)
    } else {
        None
    };
    let mut streams = Vec::with_capacity(args.connections.into());
    let mut hello = b"s3anvil-tcp/1".to_vec();
    hello.extend(args.connections.to_be_bytes());
    hello.extend(args.bytes.to_be_bytes());
    let mut peer = None;
    for _ in 0..args.connections {
        let mut stream = if let Some(listener) = &listener {
            listener.accept().await?.0
        } else {
            TcpStream::connect(args.address)
                .await
                .context("connect to calibration listener")?
        };
        let ip = stream.peer_addr()?.ip();
        ensure!(
            peer.get_or_insert(ip) == &ip,
            "expected all connections from one host"
        );
        stream.write_all(&hello).await?;
        let mut reply = vec![0; hello.len()];
        stream
            .read_exact(&mut reply)
            .await
            .context("TCP calibration handshake")?;
        ensure!(reply == hello, "incompatible TCP calibration settings");
        streams.push(stream);
    }
    drop(listener);
    let local = streams[0].local_addr()?.ip();
    let start = Instant::now();
    try_join_all(
        streams
            .into_iter()
            .map(|stream| exchange(stream, args.role, args.bytes)),
    )
    .await?;
    let elapsed = start.elapsed().as_secs_f64();
    println!(
        "{}",
        serde_json::json!({
            "transport":"tcp", "role":args.role, "local":local, "peer":peer,
            "connections":args.connections,"bytes":total,"elapsed_s":elapsed,
            "bytes_per_second":total as f64 / elapsed,
        })
    );
    Ok(())
}

async fn exchange(mut stream: TcpStream, role: Role, bytes: u64) -> Result<()> {
    match role {
        Role::Send => {
            io::copy(&mut io::repeat(0x55).take(bytes), &mut stream).await?;
            stream.shutdown().await?;
            ensure!(
                stream.read_u64().await.context("missing peer byte count")? == bytes,
                "peer byte count mismatch"
            );
        }
        Role::Receive => {
            let received = io::copy(
                &mut (&mut stream).take(bytes.saturating_add(1)),
                &mut io::sink(),
            )
            .await?;
            ensure!(
                received == bytes,
                "received {received} bytes, expected {bytes}"
            );
            stream.write_u64(received).await?;
        }
    }
    Ok(())
}
