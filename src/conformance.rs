use crate::Dataset;
use anyhow::{Context, Result, ensure};
use aws_sdk_s3::{
    Client,
    error::ProvideErrorMetadata,
    primitives::ByteStream,
    types::{
        ChecksumAlgorithm, CompletedMultipartUpload, CompletedPart, ObjectLockEnabled,
        ObjectLockLegalHold, ObjectLockLegalHoldStatus, Tag, Tagging,
    },
};

const PAYLOAD: &[u8] = b"abcdef";

pub async fn run(client: &Client, dataset: &Dataset) -> Result<()> {
    let rows = cases(client, dataset).await?;
    let failures = rows.iter().filter(|row| row["status"] == "fail").count();
    for row in rows {
        println!("{row}");
    }
    ensure!(failures == 0, "{failures} compatibility checks failed");
    Ok(())
}

pub async fn cases(client: &Client, dataset: &Dataset) -> Result<Vec<serde_json::Value>> {
    let mut rows = Vec::new();
    for (n, bucket) in dataset.buckets().enumerate() {
        let key = format!(
            "{}.conformance-{}",
            dataset.key(n as u64),
            uuid::Uuid::new_v4()
        );
        let probe = Probe {
            client,
            bucket,
            key,
        };
        let seeded = probe.seed().await?;
        let results = [
            ("byte-ranges", probe.ranges().await.map(|()| None)),
            (
                "conditional-read",
                probe.conditional(&seeded.etag).await.map(|()| None),
            ),
            (
                "conditional-copy",
                probe.copy(&seeded.etag).await.map(|()| None),
            ),
            (
                "conditional-delete",
                probe.conditional_delete().await.map(|()| None),
            ),
            (
                "checksum-rejection",
                probe.checksum_rejection().await.map(|()| None),
            ),
            ("self-copy", probe.self_copy().await.map(|()| None)),
            (
                "delimiter-pagination",
                probe.delimiter().await.map(|()| None),
            ),
            (
                "multipart-validation",
                probe.multipart_validation().await.map(|()| None),
            ),
            (
                "multipart-abort",
                probe.multipart_abort().await.map(|()| None),
            ),
            ("tag-removal", probe.remove_tags().await.map(|()| None)),
            (
                "legal-hold",
                probe.legal_hold(seeded.version.as_deref()).await,
            ),
        ];
        for (case, result) in results {
            let item = match result {
                Ok(None) => serde_json::json!({"case": case, "bucket": bucket, "status": "pass"}),
                Ok(Some(reason)) => {
                    serde_json::json!({"case": case, "bucket": bucket, "status": "unsupported", "reason": reason})
                }
                Err(error) => {
                    serde_json::json!({"case": case, "bucket": bucket, "status": "fail", "error": crate::diagnostic::clean(format!("{error:#}"))})
                }
            };
            rows.push(item);
        }
    }
    Ok(rows)
}

struct Seeded {
    etag: String,
    version: Option<String>,
}

struct Probe<'a> {
    client: &'a Client,
    bucket: &'a str,
    key: String,
}

impl Probe<'_> {
    async fn seed(&self) -> Result<Seeded> {
        let object = self
            .client
            .put_object()
            .bucket(self.bucket)
            .key(&self.key)
            .body(ByteStream::from_static(PAYLOAD))
            .send()
            .await
            .context("write conformance probe")?;
        Ok(Seeded {
            etag: object.e_tag().context("missing probe ETag")?.to_owned(),
            version: object
                .version_id()
                .filter(|id| *id != "null")
                .map(str::to_owned),
        })
    }

    async fn ranges(&self) -> Result<()> {
        let get = self.client.get_object().bucket(self.bucket).key(&self.key);
        let reply = get.clone().range("bytes=1-3").send().await?;
        ensure!(
            reply.content_range() == Some("bytes 1-3/6") && reply.content_length() == Some(3),
            "ranged GET returned incorrect headers"
        );
        ensure!(
            reply.body.collect().await?.into_bytes().as_ref() == b"bcd",
            "ranged GET returned incorrect bytes"
        );
        let denied = get
            .range("bytes=6-")
            .send()
            .await
            .err()
            .context("unsatisfiable range succeeded")?;
        ensure!(
            denied
                .raw_response()
                .is_some_and(|r| r.status().as_u16() == 416),
            "expected status 416 for an unsatisfiable range: {denied}"
        );
        Ok(())
    }

    async fn conditional(&self, etag: &str) -> Result<()> {
        let get = self.client.get_object().bucket(self.bucket).key(&self.key);
        let reply = get.clone().if_match(etag).send().await?;
        ensure!(
            reply.body.collect().await?.into_bytes().as_ref() == PAYLOAD,
            "matching conditional GET returned wrong bytes"
        );
        let denied = get
            .if_match("\"stale\"")
            .send()
            .await
            .err()
            .context("GET with stale ETag succeeded")?;
        ensure!(
            denied
                .raw_response()
                .is_some_and(|r| r.status().as_u16() == 412),
            "expected status 412 for stale GET ETag: {denied}"
        );
        let cached = self
            .client
            .head_object()
            .bucket(self.bucket)
            .key(&self.key)
            .if_none_match(etag)
            .send()
            .await
            .err()
            .context("conditional HEAD with matching ETag returned an object")?;
        ensure!(
            cached
                .raw_response()
                .is_some_and(|r| r.status().as_u16() == 304),
            "expected status 304 for matching If-None-Match: {cached}"
        );
        Ok(())
    }

    async fn copy(&self, etag: &str) -> Result<()> {
        let destination = format!("{}.copy", self.key);
        let copy = self
            .client
            .copy_object()
            .bucket(self.bucket)
            .key(&destination)
            .copy_source(format!("{}/{}", self.bucket, self.key));
        let denied = copy
            .clone()
            .copy_source_if_match("\"stale\"")
            .send()
            .await
            .err()
            .context("copy with stale source ETag succeeded")?;
        ensure!(
            denied
                .raw_response()
                .is_some_and(|r| r.status().as_u16() == 412),
            "expected status 412 for stale copy source ETag: {denied}"
        );
        let absent = self
            .client
            .head_object()
            .bucket(self.bucket)
            .key(&destination)
            .send()
            .await
            .err()
            .context("rejected copy left an object")?;
        ensure!(
            absent
                .raw_response()
                .is_some_and(|r| r.status().as_u16() == 404),
            "expected status 404 for the rejected copy destination: {absent}"
        );
        copy.copy_source_if_match(etag).send().await?;
        let reply = self
            .client
            .get_object()
            .bucket(self.bucket)
            .key(destination)
            .send()
            .await?;
        ensure!(
            reply.body.collect().await?.into_bytes().as_ref() == PAYLOAD,
            "conditional copy returned wrong bytes"
        );
        Ok(())
    }

    async fn conditional_delete(&self) -> Result<()> {
        let key = format!("{}.conditional-delete", self.key);
        let seed = self
            .client
            .put_object()
            .bucket(self.bucket)
            .key(&key)
            .body(ByteStream::from_static(PAYLOAD))
            .send()
            .await?;
        let etag = seed.e_tag().context("missing conditional delete ETag")?;
        let delete = self.client.delete_object().bucket(self.bucket).key(&key);
        let wrong = delete
            .clone()
            .if_match("\"stale\"")
            .send()
            .await
            .err()
            .context("stale conditional delete succeeded")?;
        ensure!(
            wrong
                .raw_response()
                .is_some_and(|r| r.status().as_u16() == 412),
            "expected 412 for stale conditional delete: {wrong}"
        );
        let head = self.client.head_object().bucket(self.bucket).key(&key);
        ensure!(
            head.clone().send().await?.e_tag() == Some(etag),
            "conditional delete changed the object"
        );
        delete.if_match(etag).send().await?;
        let gone = head
            .send()
            .await
            .err()
            .context("matched conditional delete kept the object")?;
        ensure!(
            gone.raw_response()
                .is_some_and(|r| r.status().as_u16() == 404),
            "expected 404 after conditional delete: {gone}"
        );
        Ok(())
    }

    async fn checksum_rejection(&self) -> Result<()> {
        use base64::{Engine, engine::general_purpose::STANDARD};

        let denied = self
            .client
            .put_object()
            .bucket(self.bucket)
            .key(&self.key)
            .body(ByteStream::from_static(b"bad"))
            .checksum_algorithm(ChecksumAlgorithm::Sha256)
            .checksum_sha256(STANDARD.encode([0; 32]))
            .send()
            .await
            .err()
            .context("PUT with incorrect checksum succeeded")?;
        ensure!(
            denied.code() == Some("BadDigest")
                && denied
                    .raw_response()
                    .is_some_and(|r| r.status().as_u16() == 400),
            "expected 400 BadDigest for incorrect checksum: {denied}"
        );
        let body = self
            .client
            .get_object()
            .bucket(self.bucket)
            .key(&self.key)
            .send()
            .await?
            .body
            .collect()
            .await?
            .into_bytes();
        ensure!(
            body.as_ref() == PAYLOAD,
            "invalid checksum request changed the object"
        );
        Ok(())
    }

    async fn self_copy(&self) -> Result<()> {
        let denied = self
            .client
            .copy_object()
            .bucket(self.bucket)
            .key(&self.key)
            .copy_source(format!("{}/{}", self.bucket, self.key))
            .send()
            .await
            .err()
            .context("self-copy without metadata changes succeeded")?;
        ensure!(
            denied.code() == Some("InvalidRequest")
                && denied
                    .raw_response()
                    .is_some_and(|r| r.status().as_u16() == 400),
            "expected 400 InvalidRequest for self-copy: {denied}"
        );
        let reply = self
            .client
            .get_object()
            .bucket(self.bucket)
            .key(&self.key)
            .send()
            .await?;
        ensure!(
            reply.body.collect().await?.into_bytes().as_ref() == PAYLOAD,
            "self-copy changed source bytes"
        );
        Ok(())
    }

    async fn delimiter(&self) -> Result<()> {
        let prefix = format!("{}/list/", self.key);
        for suffix in ["a.txt", "b/one", "b/two", "c/one"] {
            self.client
                .put_object()
                .bucket(self.bucket)
                .key(format!("{prefix}{suffix}"))
                .body(ByteStream::from_static(PAYLOAD))
                .send()
                .await?;
        }
        let mut token: Option<String> = None;
        for (page, suffix) in ["a.txt", "b/", "c/"].into_iter().enumerate() {
            let reply = self
                .client
                .list_objects_v2()
                .bucket(self.bucket)
                .prefix(&prefix)
                .delimiter("/")
                .max_keys(1)
                .set_continuation_token(token.clone())
                .send()
                .await?;
            let expected = format!("{prefix}{suffix}");
            let objects = reply.contents();
            let prefixes = reply.common_prefixes();
            ensure!(
                if page == 0 {
                    objects.len() == 1
                        && objects[0].key() == Some(expected.as_str())
                        && prefixes.is_empty()
                } else {
                    prefixes.len() == 1
                        && prefixes[0].prefix() == Some(expected.as_str())
                        && objects.is_empty()
                },
                "delimiter listing returned the wrong entry on page {}",
                page + 1
            );
            let next = reply.next_continuation_token();
            let truncated = page < 2;
            ensure!(
                reply.is_truncated().unwrap_or_default() == truncated
                    && next.is_some() == truncated
                    && next
                        .is_none_or(|value| !value.is_empty() && token.as_deref() != Some(value)),
                "invalid delimiter pagination on page {}",
                page + 1
            );
            token = next.map(str::to_owned);
        }
        Ok(())
    }

    async fn start_upload(&self, key: &str) -> Result<String> {
        let upload = self
            .client
            .create_multipart_upload()
            .bucket(self.bucket)
            .key(key)
            .send()
            .await?;
        Ok(upload
            .upload_id()
            .context("missing multipart upload ID")?
            .to_owned())
    }

    async fn upload_part(&self, key: &str, id: &str, part: i32) -> Result<CompletedPart> {
        let result = self
            .client
            .upload_part()
            .bucket(self.bucket)
            .key(key)
            .upload_id(id)
            .part_number(part)
            .body(ByteStream::from_static(PAYLOAD))
            .send()
            .await?;
        Ok(CompletedPart::builder()
            .part_number(part)
            .e_tag(result.e_tag().context("missing multipart ETag")?)
            .build())
    }

    async fn multipart_validation(&self) -> Result<()> {
        let key = format!("{}.multipart-validation", self.key);
        let id = self.start_upload(&key).await?;
        let check = async {
            let first = self.upload_part(&key, &id, 1).await?;
            let second = self.upload_part(&key, &id, 2).await?;
            let bad_etag = CompletedPart::builder()
                .part_number(1)
                .e_tag("\"wrong\"")
                .build();
            let missing = CompletedPart::builder()
                .part_number(3)
                .set_e_tag(second.e_tag.clone())
                .build();
            for (parts, code) in [
                (vec![bad_etag], "InvalidPart"),
                (vec![missing], "InvalidPart"),
                (vec![first, second], "EntityTooSmall"),
            ] {
                let denied = self
                    .client
                    .complete_multipart_upload()
                    .bucket(self.bucket)
                    .key(&key)
                    .upload_id(&id)
                    .multipart_upload(
                        CompletedMultipartUpload::builder()
                            .set_parts(Some(parts))
                            .build(),
                    )
                    .send()
                    .await
                    .err()
                    .with_context(|| {
                        format!("invalid multipart completion succeeded, expected {code}")
                    })?;
                ensure!(
                    denied.code() == Some(code)
                        && denied
                            .raw_response()
                            .is_some_and(|r| r.status().as_u16() == 400),
                    "expected 400 {code} for invalid multipart completion: {denied}"
                );
            }
            Ok::<(), anyhow::Error>(())
        }
        .await;
        let abort = self
            .client
            .abort_multipart_upload()
            .bucket(self.bucket)
            .key(&key)
            .upload_id(&id)
            .send()
            .await
            .context("abort multipart validation upload");
        match (check, abort) {
            (Err(error), Err(abort)) => Err(error).context(format!("{abort:#}")),
            (check, abort) => check.and(abort.map(|_| ())),
        }
    }

    async fn multipart_abort(&self) -> Result<()> {
        let key = format!("{}.multipart-abort", self.key);
        let id = self.start_upload(&key).await?;
        let part = self.upload_part(&key, &id, 1).await;
        let abort = self
            .client
            .abort_multipart_upload()
            .bucket(self.bucket)
            .key(&key)
            .upload_id(&id);
        let aborted = abort.clone().send().await.context("abort multipart upload");
        if let (Err(error), Err(abort)) = (&part, &aborted) {
            anyhow::bail!("{error:#}; {abort:#}");
        }
        aborted?;
        part?;
        let absent = self
            .client
            .list_objects_v2()
            .bucket(self.bucket)
            .prefix(&key)
            .send()
            .await?;
        ensure!(
            absent.contents().is_empty(),
            "aborted multipart upload left an object"
        );
        let denied = abort
            .send()
            .await
            .err()
            .context("second abort of the same upload succeeded")?;
        ensure!(
            denied.code() == Some("NoSuchUpload")
                && denied
                    .raw_response()
                    .is_some_and(|r| r.status().as_u16() == 404),
            "expected 404 NoSuchUpload after abort: {denied}"
        );
        Ok(())
    }

    async fn remove_tags(&self) -> Result<()> {
        let tag = Tag::builder().key("s3anvil").value("conformance").build()?;
        self.client
            .put_object_tagging()
            .bucket(self.bucket)
            .key(&self.key)
            .tagging(Tagging::builder().tag_set(tag).build()?)
            .send()
            .await?;
        let get = self
            .client
            .get_object_tagging()
            .bucket(self.bucket)
            .key(&self.key);
        let before = get.clone().send().await?;
        ensure!(
            before
                .tag_set()
                .iter()
                .any(|tag| tag.key() == "s3anvil" && tag.value() == "conformance"),
            "probe tag was not persisted"
        );
        self.client
            .delete_object_tagging()
            .bucket(self.bucket)
            .key(&self.key)
            .send()
            .await?;
        ensure!(
            get.send().await?.tag_set().is_empty(),
            "tags remain after deletion"
        );
        Ok(())
    }

    async fn legal_hold(&self, version: Option<&str>) -> Result<Option<&'static str>> {
        let config = match self
            .client
            .get_object_lock_configuration()
            .bucket(self.bucket)
            .send()
            .await
        {
            Ok(config) => config,
            Err(error)
                if error
                    .as_service_error()
                    .and_then(ProvideErrorMetadata::code)
                    .is_some_and(|code| {
                        matches!(
                            code,
                            "ObjectLockConfigurationNotFoundError"
                                | "NoSuchObjectLockConfiguration"
                                | "NotImplemented"
                        )
                    }) =>
            {
                return Ok(Some("Object Lock unavailable"));
            }
            Err(error) => return Err(error).context("read Object Lock configuration"),
        };
        if !config
            .object_lock_configuration()
            .is_some_and(|config| config.object_lock_enabled() == Some(&ObjectLockEnabled::Enabled))
        {
            return Ok(Some("Object Lock disabled"));
        }
        let version = version.context("Object Lock probe is missing a version ID")?;
        let set = self
            .client
            .put_object_legal_hold()
            .bucket(self.bucket)
            .key(&self.key)
            .version_id(version);
        let set_status = |status| {
            set.clone()
                .legal_hold(ObjectLockLegalHold::builder().status(status).build())
        };
        let get = self
            .client
            .get_object_legal_hold()
            .bucket(self.bucket)
            .key(&self.key)
            .version_id(version);
        let check = async {
            set_status(ObjectLockLegalHoldStatus::On).send().await?;
            let reply = get.clone().send().await?;
            ensure!(
                reply.legal_hold().and_then(|hold| hold.status())
                    == Some(&ObjectLockLegalHoldStatus::On),
                "legal hold was not persisted"
            );
            let denied = self
                .client
                .delete_object()
                .bucket(self.bucket)
                .key(&self.key)
                .version_id(version)
                .send()
                .await
                .err()
                .context("deleted a version under legal hold")?;
            ensure!(
                denied
                    .raw_response()
                    .is_some_and(|r| r.status().as_u16() == 403),
                "expected status 403 deleting a held version: {denied}"
            );
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if let Err(error) = set_status(ObjectLockLegalHoldStatus::Off).send().await {
            let error = anyhow::Error::new(error)
                .context(format!("clear legal hold for {}/{}", self.bucket, self.key));
            return match check {
                Ok(()) => Err(error),
                Err(check) => Err(check).context(format!("{error:#}")),
            };
        }
        check?;
        let released = get.send().await.context("read released legal hold")?;
        ensure!(
            released.legal_hold().and_then(|hold| hold.status())
                == Some(&ObjectLockLegalHoldStatus::Off),
            "legal hold remained active after release"
        );
        Ok(None)
    }
}
