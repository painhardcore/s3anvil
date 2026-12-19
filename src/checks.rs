pub mod pool;
use crate::{Dataset, Op};
use anyhow::{Context, Result, ensure};
use aws_sdk_s3::{
    Client,
    error::ProvideErrorMetadata,
    primitives::ByteStream,
    types::{ChecksumAlgorithm, Delete, MetadataDirective, ObjectIdentifier},
};

pub async fn retain(client: &Client, bucket: &str, key: &str, count: Option<u16>) -> Result<()> {
    use aws_sdk_s3::{
        primitives::DateTime,
        types::{ObjectLockRetention, ObjectLockRetentionMode},
    };
    let mut versions = Vec::new();
    if let Some(count) = count {
        let mut unique = std::collections::HashSet::new();
        crate::discover::visit_versions(client, bucket, key, count, false, |version| {
            if version.key() != Some(key) {
                return Ok(true);
            }
            let id = version
                .version_id()
                .filter(|id| !id.is_empty())
                .context("version missing ID")?;
            ensure!(unique.insert(id.to_owned()), "duplicate retention version");
            versions.push(Some(id.to_owned()));
            Ok(versions.len() == usize::from(count))
        })
        .await?;
        ensure!(
            versions.len() == usize::from(count),
            "expected {count} data versions of {key}, found {}",
            versions.len()
        );
    } else {
        versions.push(None);
    }
    let deadline = DateTime::from_secs(chrono::Utc::now().timestamp() + 60);
    let retention = ObjectLockRetention::builder()
        .mode(ObjectLockRetentionMode::Governance)
        .retain_until_date(deadline)
        .build();
    for version in versions {
        client
            .put_object_retention()
            .bucket(bucket)
            .key(key)
            .set_version_id(version.clone())
            .retention(retention.clone())
            .send()
            .await
            .context("set governance retention")?;
        if let Some(id) = version {
            let response = client
                .get_object_retention()
                .bucket(bucket)
                .key(key)
                .version_id(id)
                .send()
                .await
                .context("verify governance retention")?;
            let saved = response
                .retention()
                .context("missing governance retention")?;
            ensure!(
                saved.mode() == retention.mode()
                    && saved
                        .retain_until_date()
                        .is_some_and(|date| *date >= deadline),
                "retention verification failed on {key}"
            );
        }
    }
    Ok(())
}

pub async fn check(c: &Client, d: &Dataset, op: Op, n: u64, index: u64) -> Result<u64> {
    let bucket = d.bucket_for(n);
    let source = d.key(n);
    let key = format!("{source}.{op:?}-{index:016x}");
    let put = |body: &'static [u8]| {
        c.put_object()
            .bucket(bucket)
            .key(&key)
            .body(ByteStream::from_static(body))
    };
    match op {
        Op::Conditional => {
            let first = put(b"first").send().await?;
            let denied = put(b"second")
                .if_none_match("*")
                .send()
                .await
                .err()
                .context("conditional overwrite succeeded")?;
            ensure!(
                denied
                    .raw_response()
                    .is_some_and(|r| r.status().as_u16() == 412),
                "conditional overwrite: {denied}"
            );
            let etag = first.e_tag().context("missing ETag")?;
            put(b"second").if_match(etag).send().await?;
            let stale = put(b"stale").if_match(etag).send().await;
            ensure!(
                stale.is_err_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 412)),
                "stale If-Match did not return 412"
            );
            let body = c
                .get_object()
                .bucket(bucket)
                .key(key)
                .send()
                .await?
                .body
                .collect()
                .await?
                .into_bytes();
            ensure!(
                body.as_ref() == b"second",
                "conditional write changed content unexpectedly"
            );
        }
        Op::Versioned => {
            let first = put(b"first").send().await?;
            let old = first
                .version_id()
                .filter(|v| *v != "null")
                .context("versioning must be enabled")?;
            let second = put(b"second").send().await?;
            ensure!(
                second.version_id().is_some_and(|id| id != old),
                "versions share an ID"
            );
            let delete = c.delete_object().bucket(bucket).key(&key).send().await?;
            ensure!(
                delete.delete_marker() == Some(true),
                "versioned delete returned no marker"
            );
            let get = c.get_object().bucket(bucket).key(&key).send().await;
            ensure!(
                get.is_err_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 404)),
                "delete marker did not hide latest version"
            );
            let body = c
                .get_object()
                .bucket(bucket)
                .key(key)
                .version_id(old)
                .send()
                .await?
                .body
                .collect()
                .await?
                .into_bytes();
            ensure!(body.as_ref() == b"first", "old version data changed");
        }
        Op::Metadata => {
            c.copy_object()
                .bucket(bucket)
                .key(&key)
                .copy_source(format!("{bucket}/{source}"))
                .metadata_directive(MetadataDirective::Replace)
                .metadata("s3anvil-index", index.to_string())
                .send()
                .await?;
            let head = c.head_object().bucket(bucket).key(key).send().await?;
            ensure!(
                head.metadata().and_then(|m| m.get("s3anvil-index")) == Some(&index.to_string()),
                "copied metadata mismatch"
            );
        }
        Op::Append => {
            let size = d.size_for(n);
            let prefix = b"abc";
            let mut payload = vec![0; prefix.len() + size];
            payload[..prefix.len()].copy_from_slice(prefix);
            d.randomize_payload(d.seed ^ n ^ index, &mut payload[prefix.len()..]);
            let payload = bytes::Bytes::from(payload);
            put(prefix)
                .checksum_algorithm(ChecksumAlgorithm::Crc64Nvme)
                .send()
                .await?;
            put(b"")
                .body(ByteStream::from(payload.slice(prefix.len()..)))
                .write_offset_bytes(prefix.len() as i64)
                .checksum_algorithm(ChecksumAlgorithm::Crc64Nvme)
                .send()
                .await?;
            let mut body = c.get_object().bucket(bucket).key(key).send().await?.body;
            let mut offset = 0;
            while let Some(chunk) = body.next().await {
                let chunk = chunk?;
                let end = offset + chunk.len();
                ensure!(
                    payload.get(offset..end) == Some(chunk.as_ref()),
                    "append data mismatch at offset {offset}"
                );
                offset = end;
            }
            ensure!(
                offset == payload.len(),
                "truncated append readback at offset {offset}"
            );
            return Ok(size as u64);
        }
        Op::MultiDelete => {
            let keys = [format!("{key}-0"), format!("{key}-1")];
            for member in &keys {
                c.put_object().bucket(bucket).key(member).send().await?;
            }
            delete_batch(c, bucket, &keys).await?;
        }
        _ => anyhow::bail!("unexpected check operation"),
    }
    Ok(0)
}

pub async fn delete_batch(client: &Client, bucket: &str, keys: &[String]) -> Result<()> {
    let ids = keys
        .iter()
        .map(|key| ObjectIdentifier::builder().key(key).build())
        .collect::<Result<Vec<_>, _>>()?;
    let response = client
        .delete_objects()
        .bucket(bucket)
        .delete(Delete::builder().set_objects(Some(ids)).build()?)
        .send()
        .await?;
    ensure!(
        response.errors().is_empty(),
        "batch delete reported {} object errors, first {:?}",
        response.errors().len(),
        response.errors().first()
    );
    let mut missing: std::collections::HashSet<_> = keys.iter().map(String::as_str).collect();
    for entry in response.deleted() {
        let key = entry
            .key()
            .context("missing key in batch delete response")?;
        ensure!(
            missing.remove(key),
            "duplicate or unexpected deleted key {key}"
        );
    }
    ensure!(
        missing.is_empty(),
        "batch delete omitted a key: {:?}",
        missing.iter().next()
    );
    Ok(())
}

pub async fn suite(client: &Client, d: &Dataset) -> Result<()> {
    let rows = cases(client, d).await?;
    let failures = rows.iter().filter(|row| row["status"] == "fail").count();
    for row in rows {
        println!("{row}");
    }
    ensure!(failures == 0, "{failures} compatibility checks failed");
    Ok(())
}

pub async fn cases(client: &Client, d: &Dataset) -> Result<Vec<serde_json::Value>> {
    let mut rows = Vec::new();
    for (n, bucket) in d.buckets().enumerate() {
        let version = client.get_bucket_versioning().bucket(bucket).send().await;
        for op in [
            Op::Conditional,
            Op::Metadata,
            Op::MultiDelete,
            Op::Versioned,
        ] {
            let mut row = serde_json::json!({"case": op});
            if d.bucket_count() > 1 {
                row["bucket"] = serde_json::json!(bucket);
            }
            let result = if op == Op::Versioned {
                let reason = match &version {
                    Ok(v) if v.status().is_none_or(|s| s.as_str() != "Enabled") => {
                        Some("bucket versioning disabled")
                    }
                    Err(e) if e.code() == Some("NotImplemented") => Some("versioning unavailable"),
                    _ => None,
                };
                if let Some(reason) = reason {
                    row["status"] = serde_json::json!("unsupported");
                    row["reason"] = serde_json::json!(reason);
                    rows.push(row);
                    continue;
                }
                match &version {
                    Err(e) => Err(anyhow::anyhow!("query bucket versioning: {e}")),
                    Ok(_) => check(client, d, op, n as u64, 0).await,
                }
            } else {
                check(client, d, op, n as u64, 0).await
            };
            if let Err(e) = result {
                row["status"] = serde_json::json!("fail");
                row["error"] = serde_json::json!(crate::diagnostic::clean(format!("{e:#}")));
            } else {
                row["status"] = serde_json::json!("pass");
            }
            rows.push(row);
        }
    }
    Ok(rows)
}

#[derive(Clone)]
struct Generation {
    id: String,
    etag: String,
    body: bytes::Bytes,
}

struct Probe<'a> {
    writer: &'a Client,
    reader: &'a Client,
    bucket: &'a str,
    key: String,
}

impl Probe<'_> {
    async fn write(&self, id: String, body: bytes::Bytes) -> Result<Generation> {
        let response = self
            .writer
            .put_object()
            .bucket(self.bucket)
            .key(&self.key)
            .metadata("s3anvil-generation", &id)
            .body(ByteStream::from(body.clone()))
            .send()
            .await?;
        let etag = response.e_tag.context("missing ETag after overwrite")?;
        Ok(Generation { id, etag, body })
    }

    async fn get(&self) -> Result<aws_sdk_s3::operation::get_object::GetObjectOutput> {
        Ok(self
            .reader
            .get_object()
            .bucket(self.bucket)
            .key(&self.key)
            .send()
            .await?)
    }

    async fn head(&self) -> Result<aws_sdk_s3::operation::head_object::HeadObjectOutput> {
        Ok(self
            .reader
            .head_object()
            .bucket(self.bucket)
            .key(&self.key)
            .send()
            .await?)
    }

    async fn delete(&self) -> Result<()> {
        self.writer
            .delete_object()
            .bucket(self.bucket)
            .key(&self.key)
            .send()
            .await?;
        Ok(())
    }

    async fn listing(&self, expected: Option<&Generation>) -> Result<()> {
        let list = self
            .reader
            .list_objects_v2()
            .bucket(self.bucket)
            .prefix(&self.key)
            .max_keys(1)
            .send()
            .await?;
        if let Some(generation) = expected {
            ensure!(
                list.contents().first().is_some_and(|object| {
                    object.key() == Some(&self.key)
                        && object.e_tag() == Some(&generation.etag)
                        && object.size() == Some(generation.body.len() as i64)
                }),
                "stale listing for {} after generation {}",
                self.key,
                generation.id
            );
        } else {
            ensure!(
                list.contents().is_empty(),
                "deleted key remains visible: {}",
                self.key
            );
        }
        Ok(())
    }

    async fn settled(&self, candidates: &[Generation]) -> Result<Generation> {
        let head = self.head().await?;
        let version = observed_generation(
            candidates,
            head.metadata(),
            head.e_tag(),
            head.content_length(),
        )
        .context("stale or torn HEAD after overwrite")?;
        verify_read(self.get().await?, std::slice::from_ref(version)).await?;
        self.listing(Some(version)).await?;
        Ok(version.clone())
    }

    async fn overlap(&self, size: usize, rounds: u32) -> Result<Generation> {
        let stamp = uuid::Uuid::new_v4();
        let write = |generation: u64| {
            let id = format!("{stamp}-{generation}");
            let body = stamped_body(&id, generation as u8, size);
            self.write(id, body)
        };
        let mut current = write(0).await?;
        self.settled(std::slice::from_ref(&current)).await?;
        for round in 0..u64::from(rounds) {
            let first = round * 2 + 1;
            let (one, two, head, get) =
                tokio::join!(write(first), write(first + 1), self.head(), self.get());
            let versions = [current, one?, two?];
            let head = head?;
            observed_generation(
                &versions,
                head.metadata(),
                head.e_tag(),
                head.content_length(),
            )
            .with_context(|| format!("torn HEAD during overwrite round {round}"))?;
            verify_read(get?, &versions).await?;
            current = self.settled(&versions[1..]).await?;
        }
        Ok(current)
    }
}

fn stamped_body(id: &str, generation: u8, size: usize) -> bytes::Bytes {
    let mut body = vec![generation; size];
    for (index, block) in body.chunks_mut(4096).enumerate() {
        let stamp = index.to_le_bytes().into_iter().chain(id.bytes());
        for (byte, value) in block[1..].iter_mut().zip(stamp) {
            *byte = value;
        }
    }
    body.into()
}

fn observed_generation<'a>(
    candidates: &'a [Generation],
    metadata: Option<&std::collections::HashMap<String, String>>,
    etag: Option<&str>,
    length: Option<i64>,
) -> Result<&'a Generation> {
    let id = metadata
        .and_then(|m| m.get("s3anvil-generation"))
        .context("missing generation")?;
    candidates
        .iter()
        .find(|v| {
            v.id == *id && etag == Some(v.etag.as_str()) && length == Some(v.body.len() as i64)
        })
        .with_context(|| format!("unexpected generation {id}, ETag {etag:?}, length {length:?}"))
}

async fn verify_read(
    mut response: aws_sdk_s3::operation::get_object::GetObjectOutput,
    candidates: &[Generation],
) -> Result<()> {
    let version = observed_generation(
        candidates,
        response.metadata(),
        response.e_tag(),
        response.content_length(),
    )
    .context("stale or torn GET after overwrite")?;
    let mut offset = 0;
    while let Some(chunk) = response.body.next().await {
        let chunk = chunk?;
        let end = offset + chunk.len();
        ensure!(
            version.body.get(offset..end) == Some(chunk.as_ref()),
            "torn GET for generation {} at chunk offset {offset}",
            version.id
        );
        offset = end;
    }
    ensure!(
        offset == version.body.len(),
        "truncated GET for generation {}",
        version.id
    );
    Ok(())
}

pub async fn atomic<'a>(
    writer: &Client,
    reader: &Client,
    dataset: &Dataset,
    n: u64,
    index: u64,
    rounds: Option<u32>,
    peers: impl Iterator<Item = (&'a str, &'a Client)> + Clone,
) -> Result<u64> {
    let probe = Probe {
        writer,
        reader,
        bucket: dataset.bucket_for(n),
        key: format!("{}.atomic-{index:016x}", dataset.key(n)),
    };
    if let Some(rounds) = rounds {
        let version = probe.overlap(dataset.size_for(n), rounds).await?;
        for (endpoint, reader) in peers.clone() {
            let peer = Probe {
                writer,
                reader,
                bucket: probe.bucket,
                key: probe.key.clone(),
            };
            peer.settled(std::slice::from_ref(&version))
                .await
                .with_context(|| format!("final read at {endpoint}"))?;
        }
    } else {
        for generation in 0..2 {
            let body = format!("{}-{n}-{generation}", dataset.id);
            let version = probe.write(generation.to_string(), body.into()).await?;
            probe.settled(&[version]).await?;
        }
    }
    probe.delete().await?;
    probe.listing(None).await?;
    if rounds.is_some() {
        for (endpoint, reader) in peers {
            let peer = Probe {
                writer,
                reader,
                bucket: probe.bucket,
                key: probe.key.clone(),
            };
            peer.listing(None)
                .await
                .with_context(|| format!("list after delete at {endpoint}"))?;
        }
    }
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_s3::operation::get_object::GetObjectOutput;

    #[tokio::test]
    async fn concurrent_generations_and_torn_reads() -> Result<()> {
        let versions = [0, 1, 2].map(|n| Generation {
            id: n.to_string(),
            etag: format!("opaque-{n}"),
            body: stamped_body(&n.to_string(), n, 8193),
        });
        let response = |metadata: usize, etag: usize, body: bytes::Bytes| {
            GetObjectOutput::builder()
                .metadata("s3anvil-generation", &versions[metadata].id)
                .e_tag(&versions[etag].etag)
                .content_length(8193)
                .body(ByteStream::from(body))
                .build()
        };
        for (i, version) in versions.iter().enumerate() {
            verify_read(response(i, i, version.body.clone()), &versions).await?;
        }
        let stale = response(0, 0, versions[0].body.clone());
        assert!(verify_read(stale, &versions[1..]).await.is_err());
        let mismatched = response(1, 2, versions[1].body.clone());
        assert!(verify_read(mismatched, &versions).await.is_err());
        assert_eq!(stamped_body("one", 1, 1).as_ref(), &[1]);
        let mut reordered = versions[2].body.to_vec();
        reordered[..8192].rotate_left(4096);
        assert!(
            verify_read(response(2, 2, reordered.into()), &versions)
                .await
                .is_err()
        );
        let mut torn = versions[2].body.to_vec();
        torn[4096..8192].copy_from_slice(&versions[1].body[4096..8192]);
        assert!(
            verify_read(response(2, 2, torn.into()), &versions)
                .await
                .is_err()
        );
        Ok(())
    }
}
