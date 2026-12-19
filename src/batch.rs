use crate::{Dataset, wire::Conn};
use anyhow::{Context, Result, ensure};
use aws_sdk_s3::{Client, primitives::ByteStream};
use http_body_util::{BodyExt, Limited};
use hyper::StatusCode;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Kind {
    Snowball,
    Fanout,
}

#[derive(Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Batch {
    pub kind: Kind,
    pub members: u16,
}

impl Batch {
    pub fn buffered_size(self, size: usize) -> usize {
        match self.kind {
            Kind::Snowball => (size + 1024)
                .saturating_mul(usize::from(self.members))
                .saturating_add(size + 1024),
            Kind::Fanout => size
                .saturating_mul(2)
                .saturating_add(usize::from(self.members) * 256 + 4096),
        }
    }
}

fn member_key(prefix: &str, member: u16) -> String {
    format!("{prefix}/{member:04x}")
}

fn member_seed(dataset: &Dataset, batch: Batch, n: u64, member: u16) -> u64 {
    let member = if batch.kind == Kind::Snowball {
        u64::from(member)
    } else {
        0
    };
    dataset.seed ^ n.rotate_left(32) ^ member
}

pub async fn write(
    client: &Client,
    connection: &mut Conn,
    dataset: &Dataset,
    n: u64,
    batch: Batch,
) -> Result<u64> {
    let prefix = dataset.key(n);
    let bucket = dataset.bucket_for(n);
    let size = dataset.size_for(n);
    let mut payload = vec![0; size];
    match batch.kind {
        Kind::Snowball => {
            let capacity = (512 + size.next_multiple_of(512)) * usize::from(batch.members) + 1024;
            let mut archive = tar::Builder::new(Vec::with_capacity(capacity));
            for member in 0..batch.members {
                dataset.randomize_payload(member_seed(dataset, batch, n, member), &mut payload);
                let mut header = tar::Header::new_ustar();
                header.set_mode(0o644);
                header.set_size(size as u64);
                archive.append_data(
                    &mut header,
                    member_key(&prefix, member),
                    payload.as_slice(),
                )?;
            }
            client
                .put_object()
                .bucket(bucket)
                .key(format!("{prefix}.tar"))
                .metadata("snowball-auto-extract", "true")
                .content_type("application/x-tar")
                .body(ByteStream::from(archive.into_inner()?))
                .send()
                .await?;
            let first = client
                .head_object()
                .bucket(bucket)
                .key(member_key(&prefix, 0))
                .send()
                .await
                .context("first Snowball member was not extracted")?;
            ensure!(
                first.content_length() == Some(size as i64),
                "wrong extracted Snowball member size"
            );
        }
        Kind::Fanout => {
            dataset.randomize_payload(member_seed(dataset, batch, n, 0), &mut payload);
            fanout(
                connection,
                dataset.bucket_index(n),
                bucket,
                &prefix,
                payload,
                batch.members,
            )
            .await?;
        }
    }
    Ok((size as u64) * u64::from(batch.members))
}

#[derive(Deserialize)]
struct FanoutReply {
    key: String,
    #[serde(default)]
    error: Option<String>,
}

async fn fanout(
    connection: &mut Conn,
    bucket_index: usize,
    bucket: &str,
    prefix: &str,
    payload: Vec<u8>,
    count: u16,
) -> Result<()> {
    let mut keys = HashSet::with_capacity(usize::from(count));
    let mut entries = Vec::new();
    for member in 0..count {
        let key = member_key(prefix, member);
        serde_json::to_writer(&mut entries, &serde_json::json!({"key": key}))?;
        entries.push(b'\n');
        keys.insert(key);
    }
    let response = connection
        .post_form(bucket_index, bucket, prefix, Some(&entries), &payload)
        .await?;
    let status = response.status();
    let body = Limited::new(response.into_body(), 4 * 1024 * 1024)
        .collect()
        .await
        .map_err(|error| anyhow::anyhow!("read fan-out responses: {error}"))?
        .to_bytes();
    if status != StatusCode::OK {
        let body = String::from_utf8_lossy(&body);
        let code = body
            .split_once("<Code>")
            .and_then(|(_, rest)| rest.split_once("</Code>"))
            .map_or("", |(code, _)| code);
        anyhow::bail!("fan-out returned {status} {code}");
    }
    for reply in serde_json::Deserializer::from_slice(&body).into_iter::<FanoutReply>() {
        let reply = reply.context("invalid fan-out response")?;
        ensure!(
            keys.remove(&reply.key),
            "unexpected fan-out key {}",
            reply.key
        );
        if let Some(error) = reply.error.filter(|error| !error.is_empty()) {
            anyhow::bail!("fan-out key {}: {error}", reply.key);
        }
    }
    ensure!(
        keys.is_empty(),
        "fan-out response omitted {} keys",
        keys.len()
    );
    Ok(())
}

pub async fn read(
    client: &Client,
    dataset: &Dataset,
    n: u64,
    batch: Batch,
    size_only: bool,
) -> Result<u64> {
    let prefix = dataset.key(n);
    let bucket = dataset.bucket_for(n);
    let size = dataset.size_for(n);
    let mut bytes = 0;
    for member in 0..batch.members {
        let key = member_key(&prefix, member);
        let object = client.get_object().bucket(bucket).key(&key).send().await?;
        ensure!(
            object.content_length() == Some(size as i64),
            "wrong length for {bucket}/{key}"
        );
        let expected = (!size_only).then(|| member_seed(dataset, batch, n, member));
        bytes += check_body(dataset, object.body, size, expected)
            .await
            .with_context(|| format!("{bucket}/{key}"))?;
    }
    Ok(bytes)
}

pub async fn check_body(
    dataset: &Dataset,
    mut body: ByteStream,
    size: usize,
    seed: Option<u64>,
) -> Result<u64> {
    let expected = seed.map(|seed| {
        let mut bytes = vec![0; size];
        dataset.randomize_payload(seed, &mut bytes);
        bytes
    });
    let mut pos = 0usize;
    while let Some(chunk) = body.try_next().await? {
        let end = pos
            .checked_add(chunk.len())
            .context("response size overflow")?;
        ensure!(
            end <= size
                && expected
                    .as_ref()
                    .is_none_or(|bytes| bytes[pos..end] == chunk[..]),
            "response bytes differ at offset {pos}"
        );
        pos = end;
    }
    ensure!(pos == size, "truncated response body");
    Ok(pos as u64)
}
