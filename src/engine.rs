use crate::{
    Dataset, EndpointSelect, Op,
    autoterm::{AutoTerm, Sample, Stability},
    iceberg::Catalog,
    integrity,
    report::{EndpointCounts, OperationLatencies, ResultFile},
    wire::{Conn, HttpConnection, Wire},
};
use anyhow::{Context, Result, ensure};
use aws_runtime::{auth::PayloadSigningOverride, content_encoding::AwsChunkedBodyOptions};
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use aws_sdk_s3::{
    Client,
    config::RequestChecksumCalculation,
    error::ProvideErrorMetadata,
    primitives::{ByteStream, SdkBody},
    types::ChecksumAlgorithm,
};
use aws_smithy_runtime_api::{
    box_error::BoxError,
    client::{
        interceptors::{Intercept, context::BeforeTransmitInterceptorContextMut},
        runtime_components::RuntimeComponents,
    },
};
use aws_smithy_types::config_bag::ConfigBag;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::{Bytes, BytesMut};
use hdrhistogram::Histogram;
use http_body::{Body, Frame, SizeHint};
use http_body_util::BodyExt;
use hyper::{
    Method, StatusCode,
    header::{CONTENT_LENGTH, CONTENT_RANGE},
};
use sha2::{Digest, Sha256};
use std::{
    convert::Infallible,
    ops::Range,
    path::Path,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context as TaskContext, Poll},
    time::{Duration, Instant},
};
use tokio::{sync::watch, task::JoinSet};
use uuid::Uuid;

const PAYLOAD_CHUNK: usize = 64 * 1024;

pub fn validate_concurrency(concurrency: usize) -> Result<()> {
    ensure!(
        (1..=4096).contains(&concurrency),
        "concurrency must be 1..4096"
    );
    Ok(())
}

pub(crate) fn phase_buffers(d: &Dataset, op: Op, load: &crate::Load, workers: usize) -> usize {
    let per_worker = if load.post {
        d.size.saturating_mul(2).saturating_add(2048)
    } else if op == Op::ListScan && (d.has_directory_bucket() || d.worker_prefixes.is_some()) {
        let keys = d.objects.div_ceil(d.bucket_count() as u64);
        usize::try_from(keys.div_ceil(64))
            .unwrap_or(usize::MAX)
            .saturating_mul(8)
    } else {
        match op {
            Op::Atomic if load.atomic_overlap => d.size.saturating_mul(3),
            Op::MultipartPut => {
                let part = d.maximum_part_size().min(d.size);
                let pending = load.part_concurrency.unwrap_or(1) as usize;
                part.saturating_mul(pending.min(d.size.div_ceil(d.minimum_part_size())))
            }
            Op::Get | Op::Range | Op::Multipart if load.size_only || load.s3tester_legacy => 0,
            Op::Get | Op::Range | Op::Multipart => d
                .size
                .min(PAYLOAD_CHUNK)
                .saturating_mul(usize::from(load.range_concurrency.unwrap_or(1))),
            Op::Delete => usize::from(load.delete_batch_size.unwrap_or_default()) * 1024,
            Op::Stat | Op::List | Op::ListScan | Op::Restore | Op::Select => 0,
            _ => d.buffer_size(),
        }
    };
    let pool_bytes = load.live_keys.unwrap_or_default().saturating_mul(9);
    per_worker
        .saturating_mul(workers)
        .saturating_add(usize::try_from(pool_bytes).unwrap_or(usize::MAX))
}

pub fn validate_buffers(bytes: usize) -> Result<()> {
    ensure!(bytes <= 1024 * 1024 * 1024, "workload buffers exceed 1 GiB");
    Ok(())
}

fn native(dataset: &Dataset, operation: Op) -> bool {
    if operation == Op::Options {
        return true;
    }
    if dataset.has_managed_encryption() || dataset.sse_c || dataset.version_reads() {
        return false;
    }
    match operation {
        Op::Get => dataset.checksum.is_none(),
        Op::Stat | Op::Range => true,
        Op::Put => dataset.archive_class.is_none() && dataset.checksum.is_none(),
        _ => false,
    }
}

fn read_span(op: Op, size: usize, seed: u64, load: &crate::Load) -> Option<Range<usize>> {
    (op == Op::Range && size > 0).then(|| {
        if load.random_range {
            if size <= 2 {
                return 0..size;
            }
            let mut rng = fastrand::Rng::with_seed(seed.rotate_left(17));
            let length = crate::sizes::random_size(&mut rng, size - 2) + 1;
            let start = rng.usize(0..=size - length);
            return start..start + length;
        }
        load.byte_range
            .map_or_else(|| size / 2..size, |range| range.select(seed))
    })
}

fn range_header(span: &Range<usize>) -> String {
    format!("bytes={}-{}", span.start, span.end - 1)
}

fn verify_range(span: &Range<usize>, size: usize, header: Option<&str>) -> Result<()> {
    let expected = format!("bytes {}-{}/{size}", span.start, span.end - 1);
    ensure!(
        header == Some(&expected),
        "expected Content-Range {expected}, received {header:?}"
    );
    Ok(())
}

async fn wire_request(
    conn: &mut Conn,
    d: &Dataset,
    op: Op,
    (n, index): (u64, u64),
    load: &crate::Load,
    first_byte: &mut Option<Instant>,
) -> Result<u64> {
    let key = d.key(n);
    let size = d.size_for(n);
    let bucket_index = d.bucket_index(n);
    match op {
        Op::Get | Op::Put | Op::Range => {
            if op == Op::Put {
                let mut payload = vec![0; size];
                d.randomize_payload(d.seed ^ n, &mut payload);
                let response = if load.post {
                    conn.post_form(
                        bucket_index,
                        d.bucket_at(bucket_index),
                        &key,
                        None,
                        &payload,
                    )
                    .await?
                } else {
                    conn.send(bucket_index, Method::PUT, &key, None, payload.into())
                        .await?
                };
                response.into_body().collect().await?;
                return Ok(size as u64);
            }
            let range = read_span(op, size, d.seed ^ index, load);
            let request = range.as_ref().map(range_header);
            let response = conn
                .send(
                    bucket_index,
                    Method::GET,
                    &key,
                    request.as_deref(),
                    Bytes::new(),
                )
                .await?;
            if let Some(span) = &range {
                ensure!(
                    response.status() == StatusCode::PARTIAL_CONTENT,
                    "ranged GET for {key} did not return 206"
                );
                verify_range(
                    span,
                    size,
                    response
                        .headers()
                        .get(CONTENT_RANGE)
                        .and_then(|v| v.to_str().ok()),
                )?;
            }
            let mut body = response.into_body();
            let span = range.unwrap_or(0..size);
            let mut payload = ReadPayload::new(d, n, size, span.start, load);
            let mut pos = span.start;
            while let Some(frame) = body.frame().await {
                let Ok(chunk) = frame?.into_data() else {
                    continue;
                };
                if load.ttfb && first_byte.is_none() && !chunk.is_empty() {
                    *first_byte = Some(Instant::now());
                }
                let chunk = load.read_chunk(chunk, pos == span.start);
                let end = pos
                    .checked_add(chunk.len())
                    .context("response size overflow")?;
                ensure!(
                    end <= span.end && payload.matches(pos, &chunk),
                    "data mismatch in {key} at chunk offset {pos}"
                );
                pos = end;
            }
            ensure!(
                pos == span.end,
                "unexpected read length for {key}: ended at {pos}, expected {}",
                span.end
            );
            Ok((pos - span.start) as u64)
        }
        Op::Stat => {
            let head = conn
                .send(bucket_index, Method::HEAD, &key, None, Bytes::new())
                .await?;
            if let Some(class) = d.archive_class {
                let expected = aws_sdk_s3::types::StorageClass::from(class);
                let found = head
                    .headers()
                    .get("x-amz-storage-class")
                    .and_then(|value| value.to_str().ok());
                ensure!(
                    found == Some(expected.as_str()),
                    "archive storage class mismatch for {key}"
                );
            }
            ensure!(
                head.headers()
                    .get(CONTENT_LENGTH)
                    .and_then(|v| v.to_str().ok()?.parse().ok())
                    == Some(size),
                "size mismatch"
            );
            Ok(0)
        }
        Op::Options => {
            conn.options(
                bucket_index,
                &key,
                d.cors_origin.as_deref().context("missing CORS origin")?,
                d.cors_method.unwrap_or(crate::CorsMethod::Get).as_str(),
            )
            .await?;
            Ok(0)
        }
        _ => unreachable!("only native requests use the object wire"),
    }
}

macro_rules! with_digest {
    ($request:ident,$digest:expr) => {{
        use integrity::Checksum::*;
        match $digest {
            Some((Crc32 | Crc32Full, value)) => $request.checksum_crc32(value),
            Some((Crc32c | Crc32cFull, value)) => $request.checksum_crc32_c(value),
            Some((Crc64Nvme, value)) => $request.checksum_crc64_nvme(value),
            Some((Sha1, value)) => $request.checksum_sha1(value),
            Some((Sha256, value)) => $request.checksum_sha256(value),
            Some((Sha512, value)) => $request.checksum_sha512(value),
            Some((Md5, value)) => $request.content_md5(value),
            Some((Md5cs, value)) => $request.checksum_md5(value),
            Some((Xxh64, value)) => $request.checksum_xxhash64(value),
            Some((Xxh3, value)) => $request.checksum_xxhash3(value),
            Some((Xxh128, value)) => $request.checksum_xxhash128(value),
            None => $request,
        }
    }};
}

macro_rules! verify_digest {
    ($checksum:ident,$response:ident,$expected:expr) => {{
        use integrity::Checksum::*;
        let value = match $checksum {
            Crc32 | Crc32Full => $response.checksum_crc32(),
            Crc32c | Crc32cFull => $response.checksum_crc32_c(),
            Crc64Nvme => $response.checksum_crc64_nvme(),
            Sha1 => $response.checksum_sha1(),
            Sha256 => $response.checksum_sha256(),
            Sha512 => $response.checksum_sha512(),
            Md5cs => $response.checksum_md5(),
            Xxh64 => $response.checksum_xxhash64(),
            Xxh3 => $response.checksum_xxhash3(),
            Xxh128 => $response.checksum_xxhash128(),
            Md5 => None,
        };
        $checksum.verify(value, $expected)
    }};
}

pub async fn single_request(
    client: &Client,
    dataset: &Dataset,
    op: Op,
    n: u64,
    range: Option<crate::range::ReadRange>,
) -> Result<u64> {
    let target = Target {
        label: String::new(),
        client: Some(client.clone()),
        observer: None,
        backend: Backend::S3(None),
    };
    request(
        &target,
        None,
        dataset,
        op,
        (n, n),
        crate::Load {
            byte_range: range,
            ..Default::default()
        },
        &mut None,
    )
    .await
}

async fn parallel_get(
    target: &Target,
    d: &Dataset,
    key: (u64, u64),
    load: crate::Load,
    parts: u16,
    first_byte: &mut Option<Instant>,
) -> Result<u64> {
    let size = d.size_for(key.0);
    let count = usize::from(parts);
    let calls = (0..count).map(|part| async move {
        let slice = crate::range::ReadRange::partition(size, count, part);
        let mut first = None;
        let read = crate::Load {
            byte_range: Some(slice),
            range_concurrency: None,
            ..load
        };
        let bytes = request(target, None, d, Op::Range, key, read, &mut first)
            .await
            .with_context(|| format!("GET slice {} of {parts}", part + 1))?;
        Ok::<_, anyhow::Error>((bytes, first))
    });
    let mut total = 0;
    for response in futures_util::future::join_all(calls).await {
        let (bytes, at) = response?;
        total += bytes;
        if let Some(at) = at {
            *first_byte = Some(first_byte.map_or(at, |previous| previous.min(at)));
        }
    }
    ensure!(total == size as u64, "parallel GET byte count mismatch");
    Ok(total)
}

async fn request(
    target: &Target,
    conn: Option<&mut Conn>,
    d: &Dataset,
    op: Op,
    (n, index): (u64, u64),
    load: crate::Load,
    first_byte: &mut Option<Instant>,
) -> Result<u64> {
    let size_only = load.size_only;
    if native(d, op)
        && let Some(conn) = conn
    {
        return wire_request(conn, d, op, (n, index), &load, first_byte).await;
    }
    let c = target
        .client
        .as_ref()
        .context("workload requires an S3 client")?;
    let version = d
        .existing_objects
        .get(n as usize)
        .and_then(|object| object.version_id.as_deref());
    let key = d.key(n);
    let size = d.size_for(n);
    let bucket = d.bucket_for(n);
    let customer = d.customer_key.as_deref();
    match op {
        Op::Put => {
            let mut payload = vec![0; size];
            d.randomize_payload(d.seed ^ n, &mut payload);
            let digest = d.checksum.and_then(|c| c.digest(&payload));
            let request = c
                .put_object()
                .bucket(bucket)
                .key(key)
                .set_storage_class(d.archive_class.map(Into::into))
                .set_server_side_encryption(d.encryption())
                .set_ssekms_key_id(d.sse_kms_key_id.clone())
                .set_sse_customer_algorithm(customer.map(integrity::CustomerKey::algorithm))
                .set_sse_customer_key(customer.map(integrity::CustomerKey::key))
                .set_sse_customer_key_md5(customer.map(integrity::CustomerKey::md5))
                .set_checksum_algorithm(d.stored_checksum().map(Into::into))
                .body(ByteStream::from(payload));
            let reply = with_digest!(request, digest.clone()).send().await?;
            d.verify_encryption(reply.server_side_encryption(), reply.ssekms_key_id())?;
            d.verify_customer_key(reply.sse_customer_algorithm(), reply.sse_customer_key_md5())?;
            if let Some(checksum) = d.checksum {
                verify_digest!(
                    checksum,
                    reply,
                    digest.as_ref().map(|(_, value)| value.as_str())
                )?;
            }
            Ok(size as u64)
        }
        Op::Get | Op::Range => {
            let checksum = if op == Op::Get {
                d.stored_checksum()
            } else {
                None
            };
            let range = read_span(op, size, d.seed ^ index, &load);
            let response = c
                .get_object()
                .set_version_id(version.map(str::to_owned))
                .bucket(bucket)
                .key(&key)
                .set_range(range.as_ref().map(range_header))
                .set_sse_customer_algorithm(customer.map(integrity::CustomerKey::algorithm))
                .set_sse_customer_key(customer.map(integrity::CustomerKey::key))
                .set_sse_customer_key_md5(customer.map(integrity::CustomerKey::md5))
                .set_checksum_mode(checksum.map(|_| aws_sdk_s3::types::ChecksumMode::Enabled))
                .send()
                .await
                .map_err(crate::retry::sdk)?;
            ensure!(
                version.is_none() || response.version_id() == version,
                "unexpected version ID for {key}"
            );
            d.verify_encryption(response.server_side_encryption(), response.ssekms_key_id())?;
            d.verify_customer_key(
                response.sse_customer_algorithm(),
                response.sse_customer_key_md5(),
            )?;
            if let Some(checksum) = checksum {
                verify_digest!(checksum, response, None)?;
            }
            if let Some(span) = &range {
                verify_range(span, size, response.content_range())?;
            }
            let span = range.unwrap_or(0..size);
            let mut payload = ReadPayload::new(d, n, size, span.start, &load);
            let mut body = response.body;
            let mut pos = span.start;
            while let Some(chunk) = body.next().await {
                let chunk = chunk?;
                if load.ttfb && first_byte.is_none() && !chunk.is_empty() {
                    *first_byte = Some(Instant::now());
                }
                let chunk = load.read_chunk(chunk, pos == span.start);
                let end = pos
                    .checked_add(chunk.len())
                    .context("response size overflow")?;
                ensure!(
                    end <= span.end && payload.matches(pos, &chunk),
                    "data mismatch in {key} at chunk offset {pos}"
                );
                pos = end;
            }
            ensure!(
                pos == span.end,
                "unexpected read length for {key}: ended at {pos}, expected {}",
                span.end
            );
            Ok((pos - span.start) as u64)
        }
        Op::Stat => {
            let head = c
                .head_object()
                .set_version_id(version.map(str::to_owned))
                .bucket(bucket)
                .key(&key)
                .set_sse_customer_algorithm(customer.map(integrity::CustomerKey::algorithm))
                .set_sse_customer_key(customer.map(integrity::CustomerKey::key))
                .set_sse_customer_key_md5(customer.map(integrity::CustomerKey::md5))
                .send()
                .await
                .map_err(crate::retry::sdk)?;
            ensure!(
                version.is_none() || head.version_id() == version,
                "unexpected version ID for {key}"
            );
            d.verify_encryption(head.server_side_encryption(), head.ssekms_key_id())?;
            d.verify_customer_key(head.sse_customer_algorithm(), head.sse_customer_key_md5())?;
            if let Some(class) = d.archive_class {
                ensure!(
                    head.storage_class() == Some(&class.into()),
                    "archive storage class mismatch"
                );
            }
            ensure!(head.content_length() == Some(size as i64), "size mismatch");
            Ok(0)
        }
        Op::List if let Some(index) = load.cosbench_group => {
            let group = &d.cosbench_groups[index];
            let prefix = if group.list_bucket() { d.prefix() } else { key };
            let mut pages = c
                .list_objects_v2()
                .bucket(bucket)
                .prefix(&prefix)
                .into_paginator()
                .send();
            while let Some(page) = pages.next().await {
                ensure!(
                    page?
                        .contents()
                        .iter()
                        .all(|o| o.key().is_some_and(|k| k.starts_with(&prefix))),
                    "COSBench listing returned a key outside its prefix"
                );
            }
            Ok(0)
        }
        Op::List => {
            if let Some(id) = version {
                let found = crate::discover::visit_versions(
                    c,
                    bucket,
                    &key,
                    load.list_page_size.unwrap_or(1000),
                    false,
                    |entry| {
                        if load.first_object {
                            first_byte.get_or_insert_with(Instant::now);
                        }
                        if entry.key() != Some(&key) || entry.version_id() != Some(id) {
                            return Ok(false);
                        }
                        ensure!(
                            entry.size() == Some(size as i64),
                            "wrong listed size for {key} version {id}"
                        );
                        Ok(true)
                    },
                )
                .await?;
                ensure!(found, "missing {key} version {id} in listing");
                return Ok(0);
            }
            if crate::is_directory_bucket(bucket) {
                let mut pages = c
                    .list_objects_v2()
                    .bucket(bucket)
                    .prefix(d.prefix())
                    .into_paginator()
                    .send();
                while let Some(page) = pages.next().await {
                    let page = page?;
                    if load.first_object && !page.contents().is_empty() {
                        first_byte.get_or_insert_with(Instant::now);
                    }
                    if page
                        .contents()
                        .iter()
                        .any(|entry| entry.key() == Some(&key))
                    {
                        return Ok(0);
                    }
                }
                anyhow::bail!("missing {key} in listing");
            }
            let list = c
                .list_objects_v2()
                .bucket(bucket)
                .prefix(&key)
                .max_keys(1)
                .send()
                .await?;
            if load.first_object && !list.contents().is_empty() {
                *first_byte = Some(Instant::now());
            }
            ensure!(
                list.contents().first().and_then(|o| o.key()) == Some(key.as_str()),
                "missing {key} in listing"
            );
            Ok(0)
        }
        Op::ListScan => {
            let page_size = i32::from(load.list_page_size.unwrap_or(1000));
            let first = load.first_object.then_some(first_byte);
            match load.list_versions {
                Some(versions) => verify_version_listing(c, d, page_size, versions, first).await?,
                None => list_scan(c, d, page_size, first).await?,
            }
            Ok(0)
        }
        Op::ZipGet => crate::zip_workload::get(c, d, n, size_only).await,
        Op::Snowball | Op::Fanout => {
            crate::batch::write(
                c,
                conn.context("batch writes require the native S3 transport")?,
                d,
                n,
                d.batch.unwrap(),
            )
            .await
        }
        Op::BatchGet => crate::batch::read(c, d, n, d.batch.unwrap(), size_only).await,
        Op::Restore => restore(c, bucket, &key, load).await,
        Op::Select => {
            d.select_query
                .as_ref()
                .context("missing S3 Select query")?
                .execute(c, bucket, &key)
                .await
        }
        Op::AclGet => {
            let acl = c.get_object_acl().bucket(bucket).key(key).send().await?;
            validate_acl(acl.owner(), acl.grants())?;
            Ok(0)
        }
        Op::BucketAclGet => {
            let acl = c.get_bucket_acl().bucket(bucket).send().await?;
            validate_acl(acl.owner(), acl.grants())?;
            Ok(0)
        }
        Op::BucketTagging => {
            use aws_sdk_s3::types::{Tag, Tagging};

            let tag = Tag::builder().key("s3anvil-run").value(&d.id).build()?;
            c.put_bucket_tagging()
                .bucket(bucket)
                .tagging(Tagging::builder().tag_set(tag.clone()).build()?)
                .send()
                .await?;
            let reply = c.get_bucket_tagging().bucket(bucket).send().await?;
            ensure!(reply.tag_set() == [tag], "disposable bucket tag mismatch");
            Ok(0)
        }
        Op::AclPut => {
            let acl = load.acl.unwrap_or(crate::ObjectAcl::BucketOwnerFullControl);
            c.put_object_acl()
                .bucket(bucket)
                .key(key)
                .acl(acl.into())
                .send()
                .await?;
            Ok(0)
        }
        Op::Copy => {
            let destination = load
                .copy_to_bucket
                .map_or(bucket, |index| d.bucket_at(usize::from(index)));
            let reply = c
                .copy_object()
                .bucket(destination)
                .key(format!("{key}.copy"))
                .set_server_side_encryption(d.encryption())
                .set_ssekms_key_id(d.sse_kms_key_id.clone())
                .set_sse_customer_algorithm(customer.map(integrity::CustomerKey::algorithm))
                .set_sse_customer_key(customer.map(integrity::CustomerKey::key))
                .set_sse_customer_key_md5(customer.map(integrity::CustomerKey::md5))
                .set_copy_source_sse_customer_algorithm(
                    customer.map(integrity::CustomerKey::algorithm),
                )
                .set_copy_source_sse_customer_key(customer.map(integrity::CustomerKey::key))
                .set_copy_source_sse_customer_key_md5(customer.map(integrity::CustomerKey::md5))
                .copy_source(format!("{bucket}/{key}"))
                .send()
                .await?;
            if d.sse_kms_key_id.is_some() {
                d.verify_encryption(reply.server_side_encryption(), reply.ssekms_key_id())?;
            }
            Ok(0)
        }
        Op::Delete => {
            if let Some(size) = load.delete_batch_size {
                let keys = (n..d.objects)
                    .step_by(d.bucket_count())
                    .take(usize::from(size))
                    .map(|index| d.key(index))
                    .collect::<Vec<_>>();
                crate::checks::delete_batch(c, bucket, &keys).await?;
            } else {
                c.delete_object().bucket(bucket).key(key).send().await?;
            }
            Ok(0)
        }
        Op::Multipart => read_part(c, d, n, index, &key, load, first_byte).await,
        Op::Retention => {
            crate::checks::retain(c, bucket, &key, load.retention_versions).await?;
            Ok(0)
        }

        Op::Tagging => {
            use aws_sdk_s3::types::{Tag, Tagging};
            let value = n.to_string();
            let tag = Tag::builder().key("s3anvil-index").value(&value).build()?;
            c.put_object_tagging()
                .bucket(bucket)
                .key(&key)
                .tagging(Tagging::builder().tag_set(tag).build()?)
                .send()
                .await?;
            let reply = c
                .get_object_tagging()
                .bucket(bucket)
                .key(key)
                .send()
                .await?;
            ensure!(
                reply
                    .tag_set()
                    .iter()
                    .any(|t| t.key() == "s3anvil-index" && t.value() == value),
                "tag missing or incorrect"
            );
            Ok(0)
        }
        Op::Conditional | Op::Versioned | Op::Metadata | Op::Append | Op::MultiDelete => {
            crate::checks::check(c, d, op, n, index).await
        }
        Op::Mixed
        | Op::MultipartPut
        | Op::Update
        | Op::Scan
        | Op::ReadModifyWrite
        | Op::Atomic
        | Op::VersionedMixed
        | Op::CatalogRead
        | Op::CatalogCommits
        | Op::CatalogMixed
        | Op::CatalogAppend
        | Op::CatalogViews
        | Op::CatalogViewCommits
        | Op::CatalogPlan
        | Op::Options => unreachable!(),
    }
}

fn validate_acl(
    owner: Option<&aws_sdk_s3::types::Owner>,
    grants: &[aws_sdk_s3::types::Grant],
) -> Result<()> {
    ensure!(
        owner
            .and_then(|owner| owner.id())
            .is_some_and(|id| !id.is_empty())
            && grants
                .iter()
                .all(|grant| grant.permission().is_some() && grant.grantee().is_some()),
        "incomplete ACL response"
    );
    Ok(())
}

async fn restore(client: &Client, bucket: &str, key: &str, load: crate::Load) -> Result<u64> {
    use aws_sdk_s3::{
        error::ProvideErrorMetadata,
        types::{GlacierJobParameters, RestoreRequest},
    };
    let tier = load.restore_tier.unwrap_or(crate::RestoreTier::Standard);
    let request = RestoreRequest::builder()
        .days(load.restore_days.unwrap_or(1))
        .glacier_job_parameters(GlacierJobParameters::builder().tier(tier.into()).build()?)
        .build();
    if let Err(error) = client
        .restore_object()
        .bucket(bucket)
        .key(key)
        .restore_request(request)
        .send()
        .await
    {
        let code = error
            .as_service_error()
            .and_then(ProvideErrorMetadata::code);
        if load.restore_wait_s.is_none() || code != Some("RestoreAlreadyInProgress") {
            let context = format!(
                "RestoreObject {bucket}/{key}: {}",
                code.unwrap_or("request failed")
            );
            return Err(anyhow::Error::new(error).context(context));
        }
    }
    if let Some(seconds) = load.restore_wait_s {
        let head = client.head_object().bucket(bucket).key(key);
        tokio::time::timeout(Duration::from_secs(seconds), async {
            loop {
                let status = head.clone().send().await?;
                if status.restore().is_some_and(|header| {
                    header
                        .split(',')
                        .any(|attribute| attribute.trim() == r#"ongoing-request="false""#)
                }) {
                    return Ok::<(), anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        })
        .await
        .with_context(|| {
            format!("restore did not finish within {seconds}s for {bucket}/{key}")
        })??;
    }
    Ok(0)
}

fn part_lengths(dataset: &Dataset, n: u64) -> Vec<usize> {
    let max = dataset.maximum_part_size();
    let min = dataset.minimum_part_size();
    let mut remaining = dataset.size_for(n);
    let mut rng = fastrand::Rng::with_seed(dataset.seed.rotate_left(32) ^ n);
    let mut lengths = Vec::new();
    loop {
        let length = rng.usize(min..=max).min(remaining);
        lengths.push(length);
        remaining -= length;
        if remaining == 0 {
            return lengths;
        }
    }
}

struct SeededPayload {
    rng: fastrand::Rng,
    last_block: [u8; 8],
    pending: usize,
}

enum ReadPayload<'a> {
    Unchecked,
    LegacyKey(&'a [u8]),
    Buffered(Vec<u8>),
    Zero,
    Streamed(SeededPayload, Box<[u8]>),
}

impl<'a> ReadPayload<'a> {
    fn new(d: &'a Dataset, n: u64, size: usize, offset: usize, load: &crate::Load) -> Self {
        if load.size_only {
            return Self::Unchecked;
        }
        if load.s3tester_legacy {
            return Self::LegacyKey(d.existing_objects[n as usize].key.as_bytes());
        }
        if size <= PAYLOAD_CHUNK {
            let mut expected = vec![0; size];
            d.randomize_payload(d.seed ^ n, &mut expected);
            return Self::Buffered(expected);
        }
        if d.zero_payload {
            return Self::Zero;
        }
        Self::Streamed(
            SeededPayload::at(d.seed ^ n, offset),
            vec![0; PAYLOAD_CHUNK].into_boxed_slice(),
        )
    }

    fn matches(&mut self, offset: usize, chunk: &[u8]) -> bool {
        match self {
            Self::Unchecked => true,
            Self::LegacyKey(key) => {
                const S3TESTER_BLOCK: usize = 4096;
                chunk
                    .iter()
                    .enumerate()
                    .all(|(i, byte)| *byte == key[((offset + i) % S3TESTER_BLOCK) % key.len()])
            }
            Self::Buffered(expected) => expected[offset..offset + chunk.len()] == *chunk,
            Self::Zero => chunk.iter().all(|byte| *byte == 0),
            Self::Streamed(generator, scratch) => chunk.chunks(scratch.len()).all(|piece| {
                let expected = &mut scratch[..piece.len()];
                generator.fill(expected);
                expected == piece
            }),
        }
    }
}

impl SeededPayload {
    fn new(seed: u64) -> Self {
        Self {
            rng: fastrand::Rng::with_seed(seed),
            last_block: [0; 8],
            pending: 0,
        }
    }

    fn at(seed: u64, offset: usize) -> Self {
        const FASTRAND_2_5_WORD_STEP: u64 = 0x2d35_8dcc_aa6c_78a5;
        let word = (offset / 8) as u64;
        let mut payload = Self::new(seed.wrapping_add(word.wrapping_mul(FASTRAND_2_5_WORD_STEP)));
        payload.fill(&mut [0; 8][..offset % 8]);
        payload
    }

    fn fill(&mut self, data: &mut [u8]) {
        let cached = self.pending.min(data.len());
        let offset = self.last_block.len() - self.pending;
        data[..cached].copy_from_slice(&self.last_block[offset..offset + cached]);
        self.pending -= cached;
        let remaining = &mut data[cached..];
        let aligned_len = remaining.len() / 8 * 8;
        let (blocks, tail) = remaining.split_at_mut(aligned_len);
        self.rng.fill(blocks);
        if !tail.is_empty() {
            self.rng.fill(&mut self.last_block);
            tail.copy_from_slice(&self.last_block[..tail.len()]);
            self.pending = self.last_block.len() - tail.len();
        }
    }
}

#[test]
fn seeded_payload_seek_matches_previous_object_bytes() {
    let mut object = vec![0; 2 * PAYLOAD_CHUNK + 4096];
    for seed in [0, 1, u64::MAX] {
        fastrand::Rng::with_seed(seed).fill(&mut object);
        for offset in [
            0,
            1,
            7,
            8,
            9,
            PAYLOAD_CHUNK - 1,
            PAYLOAD_CHUNK,
            PAYLOAD_CHUNK + 3,
        ] {
            let mut payload = SeededPayload::at(seed, offset);
            let mut found = [0; 4096];
            payload.fill(&mut found[..37]);
            payload.fill(&mut found[37..]);
            assert_eq!(found, object[offset..offset + found.len()]);
        }
    }
}

struct PartBody {
    payload: Option<SeededPayload>,
    remaining: usize,
}

impl PartBody {
    fn stream(seed: Option<u64>, offset: usize, size: usize) -> ByteStream {
        ByteStream::new(SdkBody::retryable(move || {
            SdkBody::from_body_1_x(Self {
                payload: seed.map(|seed| SeededPayload::at(seed, offset)),
                remaining: size,
            })
        }))
    }
}

impl Body for PartBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut TaskContext<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let length = self.remaining.min(PAYLOAD_CHUNK);
        if length == 0 {
            return Poll::Ready(None);
        }
        let mut bytes = BytesMut::zeroed(length);
        if let Some(payload) = &mut self.payload {
            payload.fill(&mut bytes);
        }
        self.remaining -= length;
        Poll::Ready(Some(Ok(Frame::data(bytes.freeze()))))
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.remaining as u64)
    }

    fn is_end_stream(&self) -> bool {
        self.remaining == 0
    }
}

#[derive(Debug)]
struct PartSignature(String);

impl PartSignature {
    fn calculate(
        seed: Option<u64>,
        offset: usize,
        mut length: usize,
        checksum: Option<integrity::Checksum>,
    ) -> Result<(Self, Option<(integrity::Checksum, String)>)> {
        let mut sha = Sha256::new();
        let mut extra = checksum
            .filter(|value| *value != integrity::Checksum::Sha256)
            .map(|value| {
                ChecksumAlgorithm::from(value)
                    .as_str()
                    .parse::<aws_smithy_checksums::ChecksumAlgorithm>()
            })
            .transpose()?
            .map(aws_smithy_checksums::ChecksumAlgorithm::into_impl);
        let mut bytes = [0; PAYLOAD_CHUNK];
        let mut payload = seed.map(|seed| SeededPayload::at(seed, offset));
        while length > 0 {
            let chunk = length.min(bytes.len());
            let bytes = &mut bytes[..chunk];
            if let Some(payload) = &mut payload {
                payload.fill(bytes);
            }
            sha.update(&*bytes);
            if let Some(extra) = &mut extra {
                extra.update(bytes);
            }
            length -= chunk;
        }
        let sha = sha.finalize();
        let checksum = checksum.map(|algorithm| {
            let value = if let Some(extra) = extra {
                STANDARD.encode(extra.finalize())
            } else {
                STANDARD.encode(sha)
            };
            (algorithm, value)
        });
        Ok((Self(crate::wire::hex(&sha)), checksum))
    }
}

impl Intercept for PartSignature {
    fn name(&self) -> &'static str {
        "PartSignature"
    }

    fn modify_before_retry_loop(
        &self,
        _: &mut BeforeTransmitInterceptorContextMut<'_>,
        _: &RuntimeComponents,
        config: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let state = config.interceptor_state();
        state.store_put(AwsChunkedBodyOptions::disable_chunked_encoding());
        state.store_put(PayloadSigningOverride::Precomputed(self.0.clone()));
        Ok(())
    }
}

async fn multipart(
    c: &Client,
    d: &Dataset,
    n: u64,
    key: &str,
    part_concurrency: usize,
    endpoint: &str,
    times: &mut Vec<u64>,
) -> Result<u64> {
    let upload = Upload {
        client: c,
        dataset: d,
        n,
        key,
    };
    let id = upload.create().await?;
    let result = async {
        let parts = upload
            .parts(&id, endpoint, part_concurrency, (0, 1), times)
            .await?;
        upload.complete(&id, parts).await
    }
    .await;
    if result.is_err()
        && let Err(error) = upload.abort(&id).await
    {
        return result.context(format!("abort multipart upload: {error}"));
    }
    result
}

pub struct Upload<'a> {
    pub client: &'a Client,
    pub dataset: &'a Dataset,
    pub n: u64,
    pub key: &'a str,
}

impl Upload<'_> {
    pub async fn create(&self) -> Result<String> {
        let Self {
            client: c,
            dataset: d,
            n,
            key,
        } = *self;
        let bucket = d.bucket_for(n);
        let checksum = d.stored_checksum();
        let customer = d.customer_key.as_deref();
        let upload = c
            .create_multipart_upload()
            .bucket(bucket)
            .set_storage_class(d.archive_class.map(Into::into))
            .set_server_side_encryption(d.encryption())
            .set_ssekms_key_id(d.sse_kms_key_id.clone())
            .set_sse_customer_algorithm(customer.map(integrity::CustomerKey::algorithm))
            .set_sse_customer_key(customer.map(integrity::CustomerKey::key))
            .set_sse_customer_key_md5(customer.map(integrity::CustomerKey::md5))
            .set_checksum_algorithm(checksum.map(Into::into))
            .set_checksum_type(checksum.map(integrity::Checksum::multipart_type))
            .key(key)
            .send()
            .await?;
        Ok(upload
            .upload_id()
            .context("missing multipart upload id")?
            .to_owned())
    }
    pub async fn parts(
        &self,
        id: &str,
        endpoint: &str,
        part_concurrency: usize,
        partition: (usize, usize),
        times: &mut Vec<u64>,
    ) -> Result<Vec<CompletedPart>> {
        let Self {
            client: c,
            dataset: d,
            n,
            key,
        } = *self;
        let bucket = d.bucket_for(n);
        let checksum = d.stored_checksum();
        let customer = d.customer_key.as_deref();
        let mut pending = JoinSet::new();
        let result = async {
            let size = d.size_for(n);
            let lengths = part_lengths(d, n);
            let mut parts = Vec::with_capacity(lengths.len());
            let default_checksum = matches!(
                c.config().request_checksum_calculation(),
                None | Some(RequestChecksumCalculation::WhenSupported)
            );
            let buffered = d.checksum.is_some_and(integrity::Checksum::buffered);
            let prehash = !buffered && endpoint.starts_with("https://");
            let stream =
                prehash || (!buffered && default_checksum && endpoint.starts_with("http://"));
            let part_checksum = checksum.or(default_checksum.then_some(integrity::Checksum::Crc32));
            let seed = (!d.zero_payload).then_some(d.seed ^ n);
            let capacity = d.maximum_part_size().min(size);
            let mut buffer = BytesMut::new();
            let mut offset = 0;
            for (index, length) in lengths.into_iter().enumerate() {
                if index % partition.1 != partition.0 {
                    offset += length;
                    continue;
                }
                let number = index as i32 + 1;
                let signature = (prehash && length > 0)
                    .then(|| PartSignature::calculate(seed, offset, length, part_checksum))
                    .transpose()?;
                let (body, data) = if stream && length > 0 {
                    (PartBody::stream(seed, offset, length), Bytes::new())
                } else {
                    if buffer.capacity() < capacity {
                        buffer = BytesMut::with_capacity(capacity);
                    }
                    buffer.resize(length, 0);
                    if let Some(seed) = seed {
                        SeededPayload::at(seed, offset).fill(&mut buffer);
                    }
                    let data = buffer.freeze();
                    (ByteStream::from(data.clone()), data)
                };
                offset += length;
                let request = c
                    .upload_part()
                    .bucket(bucket)
                    .key(key)
                    .upload_id(id)
                    .part_number(number)
                    .set_sse_customer_algorithm(customer.map(integrity::CustomerKey::algorithm))
                    .set_sse_customer_key(customer.map(integrity::CustomerKey::key))
                    .set_sse_customer_key_md5(customer.map(integrity::CustomerKey::md5))
                    .set_checksum_algorithm(checksum.map(Into::into))
                    .body(body);
                let digest = d.checksum.and_then(|c| c.digest(&data));
                let request = with_digest!(request, digest.clone());
                let send = async move {
                    let start = Instant::now();
                    let part = if let Some((signature, checksum)) = signature {
                        let request = with_digest!(request, checksum);
                        request.customize().interceptor(signature).send().await
                    } else {
                        request.send().await
                    }
                    .with_context(|| format!("upload part {number}"))?;
                    if let Some((algorithm, expected)) = digest {
                        verify_digest!(algorithm, part, Some(expected.as_str()))?;
                    }
                    let completed = CompletedPart::builder()
                        .part_number(number)
                        .e_tag(part.e_tag().context("missing part ETag")?)
                        .set_checksum_crc32(part.checksum_crc32)
                        .set_checksum_crc32_c(part.checksum_crc32_c)
                        .set_checksum_crc64_nvme(part.checksum_crc64_nvme)
                        .set_checksum_sha1(part.checksum_sha1)
                        .set_checksum_sha256(part.checksum_sha256)
                        .set_checksum_xxhash128(part.checksum_xxhash128)
                        .set_checksum_xxhash3(part.checksum_xxhash3)
                        .set_checksum_xxhash64(part.checksum_xxhash64)
                        .set_checksum_sha512(part.checksum_sha512)
                        .set_checksum_md5(part.checksum_md5)
                        .build();
                    Ok::<_, anyhow::Error>((completed, data, start.elapsed().as_micros() as u64))
                };
                let ready = if part_concurrency == 1 {
                    Some(send.await?)
                } else {
                    pending.spawn(send);
                    if pending.len() == part_concurrency {
                        Some(
                            pending
                                .join_next()
                                .await
                                .context("missing pending part")???,
                        )
                    } else {
                        None
                    }
                };
                buffer = match ready {
                    Some((part, data, elapsed)) => {
                        times.push(elapsed);
                        parts.push(part);
                        data.try_into_mut().unwrap_or_default()
                    }
                    None => BytesMut::new(),
                };
            }
            while let Some(done) = pending.join_next().await {
                let (part, _, elapsed) = done??;
                times.push(elapsed);
                parts.push(part);
            }
            if part_concurrency > 1 {
                parts.sort_unstable_by_key(|part| part.part_number());
            }

            Ok(parts)
        }
        .await;
        while pending.join_next().await.is_some() {}
        result
    }

    pub async fn complete(&self, id: &str, parts: Vec<CompletedPart>) -> Result<u64> {
        let Self {
            client: c,
            dataset: d,
            n,
            key,
        } = *self;
        let bucket = d.bucket_for(n);
        let checksum = d.stored_checksum();
        let customer = d.customer_key.as_deref();
        let reply = c
            .complete_multipart_upload()
            .bucket(bucket)
            .key(key)
            .upload_id(id)
            .set_sse_customer_algorithm(customer.map(integrity::CustomerKey::algorithm))
            .set_sse_customer_key(customer.map(integrity::CustomerKey::key))
            .set_sse_customer_key_md5(customer.map(integrity::CustomerKey::md5))
            .set_checksum_type(checksum.map(integrity::Checksum::multipart_type))
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .set_parts(Some(parts))
                    .build(),
            )
            .send()
            .await?;
        d.verify_encryption(reply.server_side_encryption(), reply.ssekms_key_id())?;
        if let Some(checksum) = checksum {
            verify_digest!(checksum, reply, None)?;
        }
        Ok(d.size_for(n) as u64)
    }

    pub async fn abort(&self, id: &str) -> Result<()> {
        self.client
            .abort_multipart_upload()
            .bucket(self.dataset.bucket_for(self.n))
            .key(self.key)
            .upload_id(id)
            .send()
            .await?;
        Ok(())
    }
}

fn part_index(d: &Dataset, index: u64, count: usize, random: bool) -> usize {
    if random {
        fastrand::Rng::with_seed(d.seed.rotate_left(19) ^ index).usize(0..count)
    } else {
        ((index / d.objects) % count as u64) as usize
    }
}

async fn read_part(
    client: &Client,
    dataset: &Dataset,
    key_index: u64,
    index: u64,
    key: &str,
    load: crate::Load,
    first_byte: &mut Option<Instant>,
) -> Result<u64> {
    let lengths = part_lengths(dataset, key_index);
    let part = part_index(dataset, index, lengths.len(), load.random_parts);
    let length = lengths[part];
    let customer = dataset.customer_key.as_deref();
    let response = client
        .get_object()
        .bucket(dataset.bucket_for(key_index))
        .key(key)
        .part_number(part as i32 + 1)
        .set_sse_customer_algorithm(customer.map(integrity::CustomerKey::algorithm))
        .set_sse_customer_key(customer.map(integrity::CustomerKey::key))
        .set_sse_customer_key_md5(customer.map(integrity::CustomerKey::md5))
        .send()
        .await?;
    dataset.verify_encryption(response.server_side_encryption(), response.ssekms_key_id())?;
    dataset.verify_customer_key(
        response.sse_customer_algorithm(),
        response.sse_customer_key_md5(),
    )?;
    ensure!(
        response.content_length() == Some(length as i64),
        "unexpected length for {key} part {}",
        part + 1
    );
    let offset = lengths[..part].iter().sum::<usize>();
    let mut expected = ReadPayload::new(
        dataset,
        key_index,
        dataset.size_for(key_index),
        offset,
        &load,
    );
    let mut body = response.body;
    let mut read = 0usize;
    while let Some(chunk) = body.try_next().await? {
        if load.ttfb && first_byte.is_none() && !chunk.is_empty() {
            *first_byte = Some(Instant::now());
        }
        let end = read
            .checked_add(chunk.len())
            .context("part length overflow")?;
        ensure!(
            end <= length && expected.matches(offset + read, &chunk),
            "data mismatch in {key} part {} at offset {read}",
            part + 1
        );
        read = end;
    }
    ensure!(
        read == length,
        "truncated part {} for {key}: {read}/{length}",
        part + 1
    );
    Ok(read as u64)
}

pub async fn run_local(
    client: &tokio::sync::OnceCell<Client>,
    path: &Path,
    dataset: &Dataset,
    op: Op,
    concurrency: usize,
    load: crate::Load,
) -> Result<(std::path::PathBuf, ResultFile)> {
    let result = measure(
        client,
        dataset,
        op,
        concurrency,
        load,
        Phase {
            partition: (0, 1),
            output: path,
            remote_autoterm: None,
            ready: || Ok(()),
        },
    )
    .await?;
    let file = path.join(format!("{op:?}-{}.json", Uuid::new_v4()));
    result.save_or_print(&file)?;
    eprintln!("result {}", file.display());
    Ok((file, result))
}

pub async fn run(
    client: &tokio::sync::OnceCell<Client>,
    path: &Path,
    dataset: &Dataset,
    op: Op,
    concurrency: usize,
    load: crate::Load,
) -> Result<()> {
    let (_, result) = run_local(client, path, dataset, op, concurrency, load).await?;
    result.print()?;
    if result.clean_interruption() {
        return Err(anyhow::Error::new(crate::scenario::Interrupted)
            .context(format!("{} operations cancelled", result.cancelled)));
    }
    ensure!(
        result.first_error.is_none()
            && result.failed == 0
            && result.cancelled == 0
            && !result.interrupted,
        "{} operations failed, {} cancelled, first error: {}",
        result.failed,
        result.cancelled,
        result.first_error.as_deref().unwrap_or("none")
    );
    Ok(())
}

#[derive(Default)]
struct Tally {
    bytes: u64,
    failed: u64,
    first_error: Option<String>,
    missed: u64,
    started: u64,
    retried: u64,
    injected: u64,
    cancelled: u64,
}

async fn unless_stopped<T>(
    stop: &mut watch::Receiver<bool>,
    work: impl Future<Output = T>,
) -> Option<T> {
    tokio::select! {
        biased;
        _ = stop.wait_for(|stopped| *stopped) => None,
        out = work => Some(out),
    }
}

struct Target {
    label: String,
    client: Option<Client>,
    observer: Option<Client>,
    backend: Backend,
}

enum Backend {
    S3(Option<Arc<Wire>>),
    Iceberg(Box<Catalog>),
}

enum Connection {
    S3(Option<Conn>),
    Iceberg(HttpConnection),
}

fn select_endpoint(index: usize, in_flight: &mut [(usize, Option<Instant>)]) -> usize {
    let count = in_flight.len();
    let selected = (0..count)
        .map(|offset| (index + offset) % count)
        .min_by_key(|&endpoint| in_flight[endpoint])
        .unwrap();
    in_flight[selected].0 += 1;
    selected
}

#[cfg(test)]
#[test]
fn endpoint_selection_prefers_fewer_in_flight_operations() {
    let mut in_flight = [(3, None), (1, None), (1, None)];
    assert_eq!(select_endpoint(2, &mut in_flight), 2);
    assert_eq!(select_endpoint(2, &mut in_flight), 1);
    assert_eq!(in_flight, [(3, None), (2, None), (2, None)]);
    let now = Instant::now();
    in_flight[1].1 = Some(now);
    in_flight[2].1 = Some(now - Duration::from_millis(1));
    assert_eq!(select_endpoint(1, &mut in_flight), 2);
}

pub struct Phase<'a, Ready> {
    pub partition: (u64, u64),
    pub output: &'a Path,
    pub remote_autoterm: Option<RemoteAutoTerm>,
    pub ready: Ready,
}

pub struct RemoteAutoTerm {
    pub control: Arc<AutoTerm>,
    pub send_sample: fn(Sample) -> bool,
}

pub fn validate_phase(
    dataset: &Dataset,
    op: Op,
    load: crate::Load,
    concurrency: usize,
    shards: u64,
) -> Result<Option<u64>> {
    ensure!(
        load.start_at.is_none_or(|at| at > chrono::Utc::now()),
        "scheduled start is in the past"
    );
    op.validate_dataset(dataset)?;
    crate::cosbench::Group::resolve(dataset, op, load)?;
    load.validate_keys(op, dataset, shards)?;
    load.validate_range(op, dataset)?;
    load.validate_fault(op, dataset)?;
    if load.signed_options || load.signature_v2 {
        ensure!(
            matches!(op, Op::Get | Op::Put | Op::Stat | Op::Range)
                && native(dataset, op)
                && !dataset.anonymous
                && !dataset.has_directory_bucket()
                && !load.sdk
                && !load.post
                && load.range_concurrency.is_none()
                && load.ycsb.is_none(),
            "custom signing requires a native authenticated GET, PUT, stat or range"
        );
        if load.signature_v2 {
            ensure!(
                !load.signed_options
                    && !dataset.virtual_host
                    && dataset.endpoint.is_some()
                    && dataset
                        .endpoint
                        .iter()
                        .chain(&dataset.peer_endpoints)
                        .all(|url| url::Url::parse(url).is_ok_and(|u| u.path() == "/")),
                "Signature V2 requires path-style custom endpoints without path prefixes or extra signed options"
            );
        }
        if load.signed_options {
            crate::wire::options::Options::read()?;
        }
    }
    if let Some(parts) = load.range_concurrency {
        ensure!(
            op == Op::Get
                && (2..=64).contains(&parts)
                && dataset.minimum_size() >= usize::from(parts),
            "range concurrency requires GET with 2..64 nonempty slices per object"
        );
        validate_concurrency(concurrency.saturating_mul(parts.into()))?;
    }
    if load.paced_bytes() {
        ensure!(
            matches!(op, Op::Get | Op::Range | Op::Put | Op::MultipartPut) && load.rate.is_none(),
            "bandwidth limits require get, range, put or multipart-put without an arrival rate"
        );
        ensure!(
            [load.bandwidth, load.agent_bandwidth, load.worker_bandwidth]
                .into_iter()
                .flatten()
                .all(|n| n > 0),
            "bandwidth limits must be positive"
        );
    }
    ensure!(
        !load.sdk || (!load.post && matches!(op, Op::Get | Op::Range | Op::Stat | Op::Put)),
        "SDK selection requires get, range, stat or a standard put"
    );
    ensure!(
        load.restore_wait_s
            .is_none_or(|seconds| op == Op::Restore && (1..=86400).contains(&seconds)),
        "restore-wait requires restore and a value in 1..86400 seconds"
    );
    ensure!(
        op != Op::CatalogAppend || dataset.iceberg_data_endpoint.is_some(),
        "catalog-append requires --data-endpoint on iceberg prepare"
    );
    ensure!(
        load.rows_per_file
            .is_none_or(|rows| op == Op::CatalogAppend && (1..=65536).contains(&rows)),
        "rows-per-file requires catalog-append and a value in 1..65536"
    );
    ensure!(
        load.files_per_commit
            .is_none_or(|files| op == Op::CatalogAppend && (1..=16).contains(&files)),
        "files-per-commit requires catalog-append and a value in 1..16"
    );
    ensure!(
        load.commit_retries
            .is_none_or(|retries| op == Op::CatalogAppend && retries <= 10),
        "commit-retries requires catalog-append and a value in 0..10"
    );
    ensure!(
        !load.require_scan_files || op == Op::CatalogPlan,
        "require-scan-files requires catalog-plan"
    );
    ensure!(
        matches!(load.key_order, None | Some(crate::KeyOrder::Sequential))
            || matches!(
                op,
                Op::Get | Op::Stat | Op::Range | Op::List | Op::Mixed | Op::ZipGet
            ),
        "key sampling requires get, stat, range, list, zip-get or mixed"
    );
    ensure!(
        matches!(load.key_order, None | Some(crate::KeyOrder::Random))
            || (load.read_scope.is_none() && load.write_scope.is_none()),
        "explicit key scopes require random sampling"
    );
    ensure!(
        !op.is_catalog()
            || (load.mix.is_none()
                && !load.size_only
                && load.part_concurrency.is_none()
                && load.list_page_size.is_none()
                && load.restore_days.is_none()
                && load.restore_tier.is_none()
                && load.acl.is_none()),
        "S3 load settings cannot be used with a catalog workload"
    );
    validate_concurrency(concurrency)?;
    let scheduled =
        load.scheduled(load.default_requests(op, dataset.objects, dataset.bucket_count()))?;
    ensure!(
        scheduled.is_none_or(|count| {
            let members = dataset.batch.map_or(1, |batch| u64::from(batch.members));
            let payloads = load
                .ycsb
                .map_or(members, crate::ycsb::Profile::max_payloads);
            count
                .checked_mul(dataset.size as u64)
                .and_then(|bytes| bytes.checked_mul(payloads))
                .is_some()
        }),
        "dataset byte count overflow"
    );
    let mix = load.mixed_weights();
    ensure!(mix.total() > 0, "mix weights sum to zero");
    ensure!(
        op != Op::Mixed
            || mix.delete == 0
            || load.live_keys.is_some()
            || load.cosbench_group.is_some(),
        "delete weight requires versioned-mixed or --live-keys"
    );
    Ok(scheduled)
}

pub async fn measure(
    client: &tokio::sync::OnceCell<Client>,
    dataset: &Dataset,
    op: Op,
    concurrency: usize,
    load: crate::Load,
    phase: Phase<'_, impl FnOnce() -> Result<()>>,
) -> Result<ResultFile> {
    let Phase {
        partition,
        output,
        remote_autoterm,
        ready,
    } = phase;
    let scheduled = validate_phase(dataset, op, load, concurrency, partition.1)?;
    let trace_id = Uuid::new_v4();
    let mut d = dataset.clone();
    d.write_phase = (load.fresh_keys || load.live_keys.is_some()).then_some(trace_id);
    if d.sse_c {
        d.customer_key = Some(Arc::new(integrity::CustomerKey::from_env()?));
    }
    let d = Arc::new(d);
    let mix = load.mixed_weights();
    let sdk_only = load.range_concurrency.is_some()
        || load.sdk
        || d.has_directory_bucket()
        || load.ycsb.is_some();
    let uses_wire = !sdk_only
        && match op {
            Op::Mixed => [
                (Op::Get, mix.get),
                (Op::Put, mix.put),
                (Op::Range, mix.range),
                (Op::Stat, mix.stat),
            ]
            .into_iter()
            .any(|(op, weight)| weight > 0 && native(&d, op)),
            Op::Snowball | Op::Fanout => true,
            _ => native(&d, op),
        };
    let uses_sdk = match op {
        op if op.is_catalog() => op == Op::CatalogAppend,
        Op::Options => false,
        _ if sdk_only || d.has_managed_encryption() || d.sse_c => true,
        Op::Mixed => {
            load.live_keys.is_some()
                || mix.list != 0
                || mix.delete != 0
                || (mix.put != 0 && !native(&d, Op::Put))
                || (mix.get != 0 && !native(&d, Op::Get))
        }
        _ => !native(&d, op),
    };
    let client = if uses_sdk {
        Some(client.get_or_try_init(|| d.client()).await?)
    } else {
        None
    };
    let mut targets = Vec::new();
    for (index, endpoint) in std::iter::once(d.endpoint.as_deref())
        .chain(
            d.peer_endpoints
                .iter()
                .map(|endpoint| Some(endpoint.as_str())),
        )
        .enumerate()
    {
        let client = client.map(|client| match (d.iceberg, index, endpoint) {
            (true, _, _) | (false, 0, _) => client.clone(),
            (false, _, Some(endpoint)) => {
                Client::from_conf(client.config().to_builder().endpoint_url(endpoint).build())
            }
            _ => unreachable!(),
        });
        let observer = (op == Op::Atomic).then(|| d.observer(client.as_ref().unwrap()));
        let backend = if d.iceberg {
            Backend::Iceberg(Box::new(Catalog::open(dataset, endpoint.unwrap()).await?))
        } else if uses_wire {
            Backend::S3(Some(Arc::new(
                Wire::new(dataset, endpoint, !d.anonymous && op != Op::Options, &load).await?,
            )))
        } else {
            Backend::S3(None)
        };
        targets.push(Target {
            label: endpoint.unwrap_or("default").to_owned(),
            client,
            observer,
            backend,
        });
    }
    let targets = Arc::new(targets);
    let multiple_endpoints = targets.len() > 1;
    let weighed = load.endpoint_select == Some(EndpointSelect::Weighed);
    let in_flight = (multiple_endpoints
        && (weighed || load.endpoint_select == Some(EndpointSelect::LeastInFlight)))
    .then(|| Arc::new(Mutex::new(vec![(0, None); targets.len()])));
    let mut workers = JoinSet::new();
    let (shard, shards) = partition;
    let (key_shard, key_shards) = if op.shared_object(&d) {
        (0, 1)
    } else {
        partition
    };
    let request_timeout = load.request_timeout_ms.map(Duration::from_millis);
    ensure!(
        shards > 0
            && shard < shards
            && scheduled.is_none_or(|count| shard < count)
            && key_shards <= d.objects,
        "invalid shard"
    );
    let cosbench = crate::cosbench::Group::resolve(&d, op, load)?
        .map(|group| Arc::new(crate::cosbench::Picker::new(group, d.bucket_count())));
    let scopes = load.scoped_keys(op, &d, partition)?.map(Arc::new);
    let local_count = scheduled.map(|count| load.shard_requests(count, shard, shards));
    let local_keys = (d.objects - 1 - key_shard) / key_shards + 1;
    let sampler = crate::keys::Sampler::new(load.selection(), local_keys, d.seed);
    let mut worker_count = local_count.unwrap_or(u64::MAX).min(concurrency as u64);
    if op == Op::VersionedMixed {
        worker_count = worker_count.min(local_keys);
    }
    validate_buffers(phase_buffers(&d, op, &load, worker_count as usize))?;
    let live = if let Some(limit) = load.live_keys {
        let pool = crate::live::Pool::new(d.objects, limit, shard, shards, load.selection())?;
        let mut stop = crate::STOP.subscribe();
        let mut seeds = JoinSet::new();
        for worker in 0..worker_count {
            let d = d.clone();
            let targets = targets.clone();
            seeds.spawn(async move {
                for slot in (worker..local_keys).step_by(worker_count as usize) {
                    let n = slot * shards + shard;
                    request(
                        &targets[0],
                        None,
                        &d,
                        Op::Put,
                        (n, n),
                        crate::Load::default(),
                        &mut None,
                    )
                    .await
                    .with_context(|| format!("seed live key {}", d.key(n)))?;
                }
                Ok::<_, anyhow::Error>(())
            });
        }
        while let Some(seed) = unless_stopped(&mut stop, seeds.join_next())
            .await
            .context("live pool preparation interrupted")?
        {
            seed??;
        }
        Some(Arc::new(Mutex::new(pool)))
    } else {
        None
    };
    let version_pattern = (op == Op::VersionedMixed)
        .then(|| crate::versioned::Pattern::new(load))
        .transpose()?
        .map(Arc::new);
    let mut version_workers = match &version_pattern {
        Some(pattern) => crate::versioned::prepare(
            client.context("versioned workload requires an S3 client")?,
            d.clone(),
            local_keys,
            worker_count,
            partition,
            pattern,
        )
        .await?
        .into_iter(),
        None => Vec::new().into_iter(),
    };
    let influx = load
        .influx
        .then(crate::influx::Writer::from_env)
        .transpose()?;
    let workload_fingerprint = crate::report::workload_fingerprint(&d, op, load)?;
    ready()?;
    if let Some(seconds) = load.pause_s {
        let mut stop = crate::STOP.subscribe();
        unless_stopped(&mut stop, tokio::time::sleep(Duration::from_secs(seconds)))
            .await
            .ok_or(crate::scenario::Interrupted)?;
    }
    let start_delay_us = if let Some(at) = load.start_at {
        let delay = (at - chrono::Utc::now())
            .to_std()
            .context("scheduled start passed during preparation")?;
        let mut stop = crate::STOP.subscribe();
        unless_stopped(&mut stop, tokio::time::sleep(delay))
            .await
            .ok_or(crate::scenario::Interrupted)?;
        let offset = chrono::Utc::now() - at;
        Some(offset.num_microseconds().context("start offset overflow")?)
    } else {
        None
    };
    let ramps = cosbench
        .as_ref()
        .map(|picker| &picker.group)
        .filter(|group| group.has_ramps());
    let warmup = Duration::from_secs(ramps.map_or(0, |group| group.rampup));
    let phase_start_unix_us = chrono::Utc::now().timestamp_micros() + warmup.as_micros() as i64;
    let start = Instant::now() + warmup;
    let influx = influx
        .map(|writer| writer.start(&d, op, trace_id, shard, start))
        .transpose()?;
    let measurement_end = load
        .duration()
        .map(|seconds| start + Duration::from_secs(seconds));
    let window = ramps.and(measurement_end);
    let deadline = measurement_end
        .map(|end| end + Duration::from_secs(ramps.map_or(0, |group| group.rampdown)));
    let remote_sample = remote_autoterm.as_ref().map(|remote| remote.send_sample);
    let autoterm = remote_autoterm
        .map(|remote| remote.control)
        .or_else(|| load.autoterm.then(|| Arc::new(AutoTerm::new())));
    let mut monitors = JoinSet::new();
    if let Some(autoterm) = &autoterm {
        let autoterm = autoterm.clone();
        let finish = deadline.context("autoterm requires a deadline")?;
        monitors.spawn(async move {
            if let Some(send_sample) = remote_sample {
                autoterm.monitor(start, finish, send_sample).await;
            } else {
                let mut stability = Stability::new(load);
                autoterm
                    .monitor(start, finish, |sample| {
                        if stability.observe(sample) {
                            autoterm.stable.send_replace(true);
                            false
                        } else {
                            true
                        }
                    })
                    .await;
            }
        });
    }
    let (exhausted, pool_end) = watch::channel(false);
    let queue = load.dynamic.then(|| Arc::new(AtomicU64::new(0)));
    let repeat = u64::from(load.repeat.unwrap_or(1));
    for worker in 0..worker_count {
        let d = d.clone();
        let targets = targets.clone();
        let in_flight = in_flight.clone();
        let autoterm = autoterm.clone();
        let version_pattern = version_pattern.clone();
        let cosbench = cosbench.clone();
        let scopes = scopes.clone();
        let influx = influx.as_ref().map(|live| live.counters.clone());
        let metrics = crate::metrics::LIVE.get();
        let mut versions = version_workers.next();
        let live = live.clone();
        let exhausted = exhausted.clone();
        let mut pool_end = pool_end.clone();
        let queue = queue.clone();
        let trace_path = load
            .trace
            .then(|| output.join(format!("trace-{trace_id}-{worker}.tsv.zst")));
        workers.spawn(async move {
            use std::io::Write;
            let mut stop = crate::STOP.subscribe();
            let mut stable = autoterm.as_ref().map(|control| control.stable.subscribe());
            let mut connections: Vec<Connection> = targets
                .iter()
                .map(|target| match &target.backend {
                    Backend::S3(_) => Connection::S3(None),
                    Backend::Iceberg(_) => Connection::Iceberg(None),
                })
                .collect();
            if let Backend::S3(Some(wire)) = &targets[0].backend {
                connections[0] = Connection::S3(Some(Conn::new(wire.clone()).await?));
            }
            let mut endpoint_counts = if multiple_endpoints {
                vec![EndpointCounts::default(); targets.len()]
            } else {
                Vec::new()
            };
            let mut trace = if let Some(path) = trace_path {
                let mut stream = zstd::Encoder::new(std::fs::File::create_new(path)?, 1)?;
                write!(
                    stream,
                    "index\tkey_index\top\tstart_us\tlatency_us\tbytes\tstatus\tendpoint"
                )?;
                if op == Op::Range || (op == Op::Mixed && mix.range > 0) {
                    write!(stream, "\trange_start")?;
                }
                if op == Op::Multipart {
                    write!(stream, "\tpart_number")?;
                }
                if load.fault.is_some() {
                    write!(stream, "\tinjected_attempts")?;
                }
                if load.delete_batch_size.is_some() {
                    write!(stream, "\tdelete_batch_size\tdelete_count\tdelete_stride")?;
                }
                if load.rate.is_some() {
                    write!(stream, "\tdispatch_us\tfinish_us")?;
                }
                if let Some(metric) = load.first_metric() {
                    write!(stream, "\t{metric}_us")?;
                }
                if live.is_some() {
                    write!(stream, "\tpool_phase")?;
                }
                writeln!(stream)?;
                Some(stream)
            } else {
                None
            };
            let mut hist = Histogram::<u64>::new(3)?;
            let mut operations = OperationLatencies::default();
            let mut part_times = Vec::new();
            let mut first_bytes = load
                .first_metric()
                .map(|_| Histogram::<u64>::new(3))
                .transpose()?;
            let mut tally = Tally::default();
            let mut available = start;
            let mut last_dispatch = start;
            let mut poisson = load.rate.filter(|_| load.poisson).map(|rate| {
                crate::arrival::Poisson::new(
                    d.seed,
                    worker * shards + shard,
                    worker_count * shards,
                    rate,
                )
            });
            let stride = if versions.is_some() {
                worker_count as usize
            } else {
                concurrency
            };
            let limit = local_count.unwrap_or(u64::MAX);
            let mut assigned = (worker..limit).step_by(stride);
            let indices = std::iter::from_fn(|| match &queue {
                Some(next) => next
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |slot| {
                        (slot < limit).then(|| slot + 1)
                    })
                    .ok(),
                None => assigned.next(),
            });
            for index in indices {
                let remaining = || {
                    if queue.is_some() {
                        1
                    } else {
                        local_count.map_or(0, |count| (count - 1 - index) / stride as u64 + 1)
                    }
                };
                if stable.as_ref().is_some_and(|stable| *stable.borrow()) {
                    break;
                }
                if *stop.borrow() || (live.is_some() && *pool_end.borrow()) {
                    tally.cancelled += remaining();
                    break;
                }
                let (global_index, key_slot) = if repeat == 1 {
                    let global = index * shards + shard;
                    (global, sampler.select(index, global))
                } else {
                    let group = index / repeat;
                    let global = group * shards + shard;
                    (
                        global * repeat + index % repeat,
                        sampler.select(group, global),
                    )
                };
                let n = if let Some(size) = load.delete_batch_size {
                    let buckets = d.bucket_count() as u64;
                    global_index / buckets * buckets * u64::from(size) + global_index % buckets
                } else if load.fresh_keys {
                    global_index
                } else {
                    key_slot * key_shards + key_shard
                };
                let index = global_index;
                if load.paced_bytes() {
                    let size = d.size_for(n);
                    let volume =
                        read_span(op, size, d.seed ^ index, &load).map_or(size, |r| r.len());
                    let due = last_dispatch
                        .checked_add(load.byte_interval(volume, worker_count, shards)?)
                        .context("bandwidth delay overflow")?;
                    let due = deadline.map_or(due, |end| end.min(due));
                    let wait = async {
                        let sleep = tokio::time::sleep_until(due.into());
                        if let Some(stable) = &mut stable {
                            tokio::select! {
                                _=stable.wait_for(|done|*done)=>false,
                                _=sleep=>true,
                            }
                        } else {
                            sleep.await;
                            true
                        }
                    };
                    match unless_stopped(&mut stop, wait).await {
                        None => {
                            tally.cancelled += remaining();
                            break;
                        }
                        Some(false) => break,
                        Some(true) => last_dispatch = Instant::now(),
                    }
                }
                let begin = if let Some(rate) = load.rate {
                    let offset = match &mut poisson {
                        Some(stream) => stream.next_offset(),
                        None => crate::arrival::offset(
                            index,
                            rate,
                            load.burst_size,
                            load.end_rate.zip(load.duration_s),
                        ),
                    };
                    let due = start.checked_add(offset).context("arrival time overflow")?;
                    if load.poisson && deadline.is_some_and(|end| due >= end) {
                        break;
                    }
                    if due < available {
                        if !load.poisson && deadline.is_some_and(|end| available >= end) {
                            tally.missed += remaining();
                            break;
                        }
                        tally.missed += 1;
                        continue;
                    }
                    let arrival = async {
                        let due = tokio::time::sleep_until(due.into());
                        if let Some(stable) = &mut stable {
                            tokio::select! {
                                biased;
                                _ = stable.wait_for(|ready| *ready) => false,
                                _ = due => true,
                            }
                        } else {
                            due.await;
                            true
                        }
                    };
                    let arrived = if live.is_some() {
                        tokio::select! {
                            _ = pool_end.wait_for(|done| *done) => None,
                            due = unless_stopped(&mut stop, arrival) => due,
                        }
                    } else {
                        unless_stopped(&mut stop, arrival).await
                    };
                    match arrived {
                        Some(true) => {}
                        Some(false) => break,
                        None => {
                            tally.cancelled += remaining();
                            break;
                        }
                    }
                    if deadline.is_some_and(|end| Instant::now() >= end) {
                        if load.poisson {
                            available = Instant::now();
                            tally.missed += 1;
                            continue;
                        }
                        tally.missed += remaining();
                        break;
                    }
                    due
                } else {
                    let now = Instant::now();
                    if deadline.is_some_and(|end| now >= end) {
                        break;
                    }
                    now
                };
                let operation = match &version_pattern {
                    Some(pattern) => pattern.pick(tally.started),
                    None if op == Op::Mixed => {
                        let slot = if live.is_some() {
                            index / shards
                        } else {
                            index
                        };
                        load.sequence
                            .map_or_else(|| mix.pick(slot), |seq| seq.pick(slot))
                    }
                    None if op == Op::CatalogMixed => {
                        if index.is_multiple_of(5) {
                            Op::CatalogCommits
                        } else {
                            Op::CatalogRead
                        }
                    }
                    None => op,
                };
                let selected = versions
                    .as_ref()
                    .and_then(|versions| versions.select(operation, index));
                let n = match (&versions, selected) {
                    (Some(versions), Some(selected)) => versions.key_index(selected),
                    _ if let Some(picker) = &cosbench => picker.pick(operation, d.seed ^ index),
                    _ => scopes
                        .as_ref()
                        .and_then(|scopes| scopes[usize::from(operation == Op::Put)].as_ref())
                        .map_or(n, |keys| keys.sample(d.seed ^ index)),
                };
                let reservation = live.as_ref().map(|pool| {
                    let fresh = d
                        .objects
                        .checked_add(index)
                        .context("live key index overflow")?;
                    pool.lock()
                        .unwrap()
                        .reserve(operation, d.seed ^ index, fresh)
                });
                let n = match reservation {
                    Some(Ok(key)) => key,
                    Some(Err(error)) => {
                        let first = !exhausted.send_replace(true);
                        tally.cancelled += local_count.map_or(u64::from(first), |_| remaining());
                        tally.first_error.get_or_insert_with(|| {
                            format!(
                                "reserve live key for {operation:?} at index {index}: {error:#}"
                            )
                        });
                        break;
                    }
                    None => n,
                };
                tally.started += 1;
                let offset = if multiple_endpoints {
                    (index % targets.len() as u64) as usize
                } else {
                    0
                };
                let endpoint = in_flight.as_ref().map_or(offset, |counts| {
                    select_endpoint(
                        if weighed { 0 } else { offset },
                        &mut counts.lock().unwrap(),
                    )
                });
                let target = &targets[endpoint];
                let mut first_byte = None;
                let dispatched = (trace.is_some() && load.rate.is_some()).then(Instant::now);
                let previous_injected = tally.injected;
                let request = async {
                    if operation == Op::MultipartPut {
                        part_times.clear();
                        multipart(
                            target.client.as_ref().context("missing multipart client")?,
                            &d,
                            n,
                            &d.key(n),
                            load.part_concurrency.unwrap_or(1) as usize,
                            &target.label,
                            &mut part_times,
                        )
                        .await
                    } else if let Some(profile) = load.ycsb {
                        profile
                            .request(
                                target.client.as_ref().context("missing YCSB client")?,
                                &d,
                                operation,
                                n,
                                index,
                            )
                            .await
                    } else if let Some(versions) = &mut versions {
                        versions
                            .request(
                                target.client.as_ref().unwrap(),
                                &d,
                                operation,
                                selected,
                                index,
                                load.size_only,
                            )
                            .await
                    } else if let Some(observer) = &target.observer {
                        crate::checks::atomic(
                            target.client.as_ref().unwrap(),
                            observer,
                            &d,
                            n,
                            index,
                            load.atomic_overlap
                                .then_some(load.atomic_rounds.unwrap_or(1)),
                            targets
                                .iter()
                                .filter(|peer| {
                                    peer.label
                                        != d.observe_endpoint
                                            .as_ref()
                                            .unwrap_or(&target.label)
                                            .as_str()
                                })
                                .map(|peer| (peer.label.as_str(), peer.client.as_ref().unwrap())),
                        )
                        .await
                    } else {
                        match (&target.backend, &mut connections[endpoint]) {
                            (Backend::Iceberg(catalog), Connection::Iceberg(connection))
                                if operation == Op::CatalogAppend =>
                            {
                                catalog
                                    .append(
                                        connection,
                                        target.client.as_ref().unwrap(),
                                        n,
                                        crate::snapshot::Append {
                                            phase: trace_id,
                                            index,
                                            files: crate::snapshot::Files {
                                                rows: load.rows_per_file.unwrap_or(1024),
                                                count: load.files_per_commit.unwrap_or(1),
                                            },
                                            retries: load.commit_retries.unwrap_or(3),
                                        },
                                        &mut tally.retried,
                                    )
                                    .await
                            }
                            (Backend::Iceberg(catalog), Connection::Iceberg(connection)) => {
                                catalog
                                    .request(
                                        connection,
                                        operation,
                                        n,
                                        index,
                                        trace_id,
                                        load.require_scan_files,
                                    )
                                    .await
                            }
                            (Backend::S3(wire), Connection::S3(connection)) => {
                                let mut retries = load.read_retries.unwrap_or(0);
                                let mut delay =
                                    Duration::from_millis(load.retry_delay_ms.unwrap_or(20));
                                loop {
                                    first_byte = None;
                                    let mut attempt = load;
                                    attempt.fault = load.injected(index, retries);
                                    let result = async {
                                        if let Some(fault) = attempt.fault {
                                            tally.injected += 1;
                                            if fault == crate::fault::Fault::Reset {
                                                *connection = None;
                                            }
                                            fault.inject().await?;
                                        }
                                        if let Some(parts) = attempt.range_concurrency {
                                            return parallel_get(
                                                target,
                                                &d,
                                                (n, index),
                                                attempt,
                                                parts,
                                                &mut first_byte,
                                            )
                                            .await;
                                        }
                                        if connection.is_none()
                                            && let Some(wire) = wire
                                        {
                                            *connection = Some(Conn::new(wire.clone()).await?);
                                        }
                                        request(
                                            target,
                                            connection.as_mut(),
                                            &d,
                                            operation,
                                            (n, index),
                                            attempt,
                                            &mut first_byte,
                                        )
                                        .await
                                    }
                                    .await;
                                    if retries == 0
                                        || !result.as_ref().is_err_and(crate::retry::eligible)
                                    {
                                        break result;
                                    }
                                    let retry_at = Instant::now() + delay;
                                    if deadline.is_some_and(|end| retry_at >= end) {
                                        break result;
                                    }
                                    tokio::time::sleep_until(retry_at.into()).await;
                                    if deadline.is_some_and(|end| Instant::now() >= end) {
                                        break result;
                                    }
                                    delay = (delay * 2).min(Duration::from_secs(60));
                                    retries -= 1;
                                    tally.retried += 1;
                                }
                            }
                            _ => unreachable!(),
                        }
                    }
                };
                let response = unless_stopped(
                    &mut stop,
                    std::pin::pin!(async {
                        if let Some(timeout) = request_timeout {
                            tokio::time::timeout(timeout, request)
                                .await
                                .context("request timed out")?
                        } else {
                            request.await
                        }
                    }),
                )
                .await;
                if let Some(counts) = &in_flight {
                    let mut counts = counts.lock().unwrap();
                    counts[endpoint].0 -= 1;
                    if weighed {
                        counts[endpoint].1 = Some(Instant::now());
                    }
                }
                let Some(mut response) = response else {
                    tally.cancelled += if stable.as_ref().is_some_and(|stable| *stable.borrow()) {
                        1
                    } else {
                        remaining().max(1)
                    };
                    break;
                };
                let finish = Instant::now();
                if window.is_some_and(|end| begin < start || finish > end) {
                    tally.started -= 1;
                    if let Err(error) = response {
                        tally.first_error.get_or_insert_with(|| {
                            format!("COSBench outside runtime at {}: {error:#}", d.key(n))
                        });
                    }
                    continue;
                }
                let latency = finish.duration_since(begin).as_micros() as u64;
                if let Some(pool) = &live {
                    let mut confirmed = response.is_ok();
                    if matches!(operation, Op::Put | Op::Delete) && !confirmed {
                        let check = crate::live::confirm_mutation(
                            target.client.as_ref().context("missing live pool client")?,
                            &d,
                            operation,
                            n,
                        );
                        let deadline = request_timeout.unwrap_or(Duration::from_secs(30));
                        let outcome =
                            unless_stopped(&mut stop, tokio::time::timeout(deadline, check)).await;
                        let detail = match outcome {
                            Some(Ok(Ok(()))) => {
                                confirmed = true;
                                format!("{operation:?} failed but its effect was verified")
                            }
                            Some(Ok(Err(error))) => format!("live mutation unconfirmed: {error:#}"),
                            Some(Err(_)) => "live mutation check timed out".into(),
                            None => "live mutation check interrupted".into(),
                        };
                        response = response.context(detail);
                    }
                    pool.lock().unwrap().finish(operation, n, confirmed);
                }
                let operation = load
                    .ycsb
                    .map_or(operation, |profile| profile.label(operation));
                let ttfb = if response.is_ok() {
                    first_byte.map(|at| at.duration_since(begin).as_micros() as u64)
                } else {
                    None
                };
                if let Some(autoterm) = &autoterm {
                    autoterm.record(&response);
                }
                if let Some(metrics) = metrics {
                    metrics
                        .lock()
                        .unwrap()
                        .entry(("Live", op))
                        .or_default()
                        .record(&response);
                }
                if let Some(influx) = &influx {
                    influx.record(&response);
                }
                if let Some(trace) = &mut trace {
                    write!(
                        trace,
                        "{index}\t{n}\t{operation:?}\t{}\t{latency}\t{}\t{}\t{}",
                        begin.duration_since(start).as_micros(),
                        response.as_ref().copied().unwrap_or(0),
                        if response.is_ok() { "ok" } else { "error" },
                        target.label
                    )?;
                    if op == Op::Range || (op == Op::Mixed && mix.range > 0) {
                        write!(trace, "\t")?;
                        if let Some(span) =
                            read_span(operation, d.size_for(n), d.seed ^ index, &load)
                        {
                            write!(trace, "{}", span.start)?;
                        }
                    }
                    if op == Op::Multipart {
                        let part =
                            part_index(&d, index, part_lengths(&d, n).len(), load.random_parts);
                        write!(trace, "\t{}", part + 1)?;
                    }
                    if load.fault.is_some() {
                        write!(trace, "\t{}", tally.injected - previous_injected)?;
                    }
                    if let Some(batch) = load.delete_batch_size {
                        let stride = d.bucket_count() as u64;
                        let count = u64::from(batch).min((d.objects - n).div_ceil(stride));
                        write!(trace, "\t{batch}\t{count}\t{stride}")?;
                    }
                    if let Some(at) = dispatched {
                        write!(
                            trace,
                            "\t{}\t{}",
                            at.duration_since(start).as_micros(),
                            finish.duration_since(start).as_micros()
                        )?;
                    }
                    if load.first_metric().is_some() {
                        write!(trace, "\t")?;
                        if let Some(ttfb) = ttfb {
                            write!(trace, "{ttfb}")?;
                        }
                    }
                    if live.is_some() {
                        write!(trace, "\t{trace_id}")?;
                    }
                    writeln!(trace)?;
                }
                match response {
                    Ok(size) => {
                        hist.record(latency)?;
                        if operation == Op::MultipartPut {
                            operations.record_parts(&part_times)?;
                        }
                        if operation != op {
                            operations.record(operation, latency)?;
                        }
                        if let Some((hist, ttfb)) = first_bytes.as_mut().zip(ttfb) {
                            hist.record(ttfb)?;
                        }
                        tally.bytes += size;
                        if let Some(counts) = endpoint_counts.get_mut(endpoint) {
                            counts.successful += 1;
                            counts.bytes += size;
                        }
                    }
                    Err(e) => {
                        tally.failed += 1;
                        if let Some(counts) = endpoint_counts.get_mut(endpoint) {
                            counts.failed += 1;
                        }
                        tally.first_error.get_or_insert_with(|| {
                            format!("{} at {}: {e:#}", d.key(n), target.label)
                        });
                    }
                }
                available = Instant::now();
            }
            if let Some(trace) = trace {
                trace.finish()?;
            }
            Ok::<_, anyhow::Error>((hist, operations, first_bytes, tally, endpoint_counts))
        });
    }
    let mut stop = crate::STOP.subscribe();
    let mut hist = Histogram::<u64>::new(3)?;
    let mut operations = OperationLatencies::default();
    let mut first_bytes = load
        .first_metric()
        .map(|_| Histogram::<u64>::new(3))
        .transpose()?;
    let mut total = Tally::default();
    let mut endpoints = std::collections::BTreeMap::new();
    while let Some(worker) = workers.join_next().await {
        let (h, ops, times, t, counts) = worker??;
        operations.add(ops)?;
        for (target, count) in targets.iter().zip(counts) {
            endpoints
                .entry(target.label.clone())
                .or_insert_with(EndpointCounts::default)
                .add(count)?;
        }
        hist.add(h)?;
        if let Some((total, sample)) = first_bytes.as_mut().zip(times) {
            total.add(sample)?;
        }
        total.bytes += t.bytes;
        total.failed += t.failed;
        total.missed += t.missed;
        total.started += t.started;
        total.retried += t.retried;
        total.injected += t.injected;
        total.cancelled += t.cancelled;
        total.first_error = total.first_error.or(t.first_error);
    }
    monitors.abort_all();
    let stable = autoterm.is_some_and(|control| *control.stable.borrow());
    let exhausted = *pool_end.borrow();
    if !stable
        && !exhausted
        && load.delete_batch_size.is_none()
        && let Some(deadline) = deadline
    {
        unless_stopped(&mut stop, tokio::time::sleep_until(deadline.into())).await;
    }
    let end = Instant::now();
    let interrupted = *stop.borrow();
    if interrupted && let Some(next) = queue {
        total.cancelled +=
            local_count.context("missing dynamic request count")? - next.load(Ordering::Relaxed);
    }
    if let Some(influx) = influx {
        influx.finish(end).await;
    }
    if !interrupted && let Some(pool) = live {
        let pool = Arc::into_inner(pool)
            .context("live workers still active")?
            .into_inner()
            .unwrap();
        if let Err(error) = pool
            .verify(client.context("missing live pool client")?, &d)
            .await
        {
            total
                .first_error
                .get_or_insert_with(|| format!("live inventory: {error:#}"));
        }
    }
    let mut result = ResultFile {
        version: 1,
        shard: None,
        tool_version: env!("CARGO_PKG_VERSION").into(),
        dataset: d.id.clone(),
        workload_fingerprint: Some(workload_fingerprint),
        size: d.size,
        objects: d.objects,
        agents: shards,
        min_size: d.min_size,
        minimum_payload_size: Some(d.minimum_size()),
        archive_class: d.archive_class,
        batch: d.batch,
        trace_id: load.trace.then(|| trace_id.to_string()),
        scheduled: if stable {
            hist.len() + total.failed + total.cancelled + total.missed
        } else {
            local_count.unwrap_or(total.started + total.missed + u64::from(exhausted))
        },
        missed: total.missed,
        started: total.started,
        retried: total.retried,
        injected: total.injected,
        cancelled: total.cancelled,
        interrupted,
        stable,
        load,
        op,
        concurrency,
        successful: hist.len(),
        failed: total.failed,
        bytes: total.bytes,
        elapsed_s: window
            .map_or(end, |limit| end.min(limit))
            .saturating_duration_since(start)
            .max(Duration::from_nanos(1))
            .as_secs_f64(),
        start_delay_us,
        phase_start_unix_us: Some(phase_start_unix_us),
        agent_start_spread_us: None,
        first_error: total.first_error.map(crate::diagnostic::clean),
        endpoints,
        latency_us: crate::report::buckets(hist),
        operation_latency_us: Default::default(),
        upload_parts: None,
        first_byte_us: Vec::new(),
        first_object_us: Vec::new(),
    };
    operations.store(&mut result);
    result.set_first_histogram(first_bytes);
    Ok(result)
}

async fn list_scan(
    client: &Client,
    dataset: &Dataset,
    page_size: i32,
    mut first: Option<&mut Option<Instant>>,
) -> Result<()> {
    let prefix = dataset.prefix();
    let stride = dataset.bucket_count() as u64;
    for (offset, bucket) in dataset.buckets().enumerate() {
        let mut next = None;
        let mut expected = (offset as u64..dataset.objects).step_by(dataset.bucket_count());
        let mut remaining = (dataset.objects - offset as u64).div_ceil(stride);
        let mut seen = if crate::is_directory_bucket(bucket) || dataset.worker_prefixes.is_some() {
            let words = remaining.div_ceil(64) as usize;
            let mut seen = Vec::new();
            seen.try_reserve_exact(words)
                .context("allocate directory bucket listing buffer")?;
            seen.resize(words, 0u64);
            Some(seen)
        } else {
            None
        };
        loop {
            let page = client
                .list_objects_v2()
                .bucket(bucket)
                .prefix(&prefix)
                .max_keys(page_size)
                .set_continuation_token(next.clone())
                .send()
                .await?;
            if !page.contents().is_empty()
                && let Some(at) = first.take()
            {
                *at = Some(Instant::now());
            }
            for object in page.contents() {
                let key = object.key().context("listing missing key")?;
                let n = if let Some(seen) = &mut seen {
                    let n = dataset.key_index(key).context("invalid listed key index")?;
                    ensure!(
                        n < dataset.objects && n % stride == offset as u64 && key == dataset.key(n),
                        "listed extra key {bucket}/{key}"
                    );
                    let position = n / stride;
                    let word = &mut seen[(position / 64) as usize];
                    let bit = 1u64 << (position % 64);
                    ensure!(*word & bit == 0, "listed duplicate key {bucket}/{key}");
                    *word |= bit;
                    remaining -= 1;
                    n
                } else {
                    let n = expected
                        .next()
                        .with_context(|| format!("listed extra key {bucket}/{key}"))?;
                    let expected_key = dataset.key(n);
                    ensure!(
                        key == expected_key,
                        "expected key {bucket}/{expected_key}, listed {key}"
                    );
                    n
                };
                ensure!(
                    object
                        .size()
                        .is_some_and(|size| size == dataset.size_for(n) as i64),
                    "listed size mismatch for {bucket}/{key}"
                );
            }
            if page.is_truncated() != Some(true) {
                if seen.is_some() {
                    ensure!(
                        remaining == 0,
                        "listing missing {remaining} keys in {bucket}"
                    );
                } else if let Some(n) = expected.next() {
                    anyhow::bail!("listing missing {bucket}/{}", dataset.key(n));
                }
                break;
            }
            let token = page
                .next_continuation_token()
                .context("missing list continuation token")?;
            ensure!(
                !page.contents().is_empty() && next.as_deref() != Some(token),
                "list did not advance in {bucket}"
            );
            next = Some(token.to_owned());
        }
    }
    Ok(())
}

async fn verify_version_listing(
    client: &Client,
    dataset: &Dataset,
    page_size: i32,
    versions: u16,
    mut first: Option<&mut Option<Instant>>,
) -> Result<()> {
    let prefix = dataset.prefix();
    let stride = dataset.bucket_count() as u64;
    for (offset, bucket) in dataset.buckets().enumerate() {
        let mut remaining = (dataset.objects - offset as u64).div_ceil(stride);
        let mut current: Option<(u64, String)> = None;
        let mut seen = 0;
        let mut markers = (None, None);
        loop {
            let page = client
                .list_object_versions()
                .bucket(bucket)
                .prefix(&prefix)
                .max_keys(page_size)
                .set_key_marker(markers.0.clone())
                .set_version_id_marker(markers.1.clone())
                .send()
                .await?;
            ensure!(
                page.delete_markers().is_empty(),
                "unexpected delete marker in {bucket}"
            );
            if !page.versions().is_empty()
                && let Some(at) = first.take()
            {
                *at = Some(Instant::now());
            }
            for version in page.versions() {
                let key = version.key().context("listing missing key")?;
                if current.as_ref().is_none_or(|(_, last)| key != last) {
                    ensure!(
                        current.is_none() || seen == versions,
                        "listed {seen} of {versions} versions before {bucket}/{key}"
                    );
                    let n = dataset.key_index(key).context("invalid listed key index")?;
                    ensure!(
                        n < dataset.objects
                            && n % stride == offset as u64
                            && key == dataset.key(n)
                            && current.as_ref().is_none_or(|(_, last)| key > last.as_str())
                            && remaining > 0,
                        "listed extra or unordered key {bucket}/{key}"
                    );
                    remaining -= 1;
                    current = Some((n, key.to_owned()));
                    seen = 0;
                }
                let n = current.as_ref().context("missing listed key")?.0;
                seen += 1;
                ensure!(
                    seen <= versions
                        && version.version_id().is_some_and(|id| id != "null")
                        && version
                            .size()
                            .is_some_and(|size| size == dataset.size_for(n) as i64),
                    "unexpected version of {bucket}/{key}, check that bucket versioning is enabled"
                );
            }
            if page.is_truncated() != Some(true) {
                ensure!(
                    current.is_none_or(|_| seen == versions),
                    "listed {seen} of {versions} versions for the last key in {bucket}"
                );
                ensure!(
                    remaining == 0,
                    "version listing missing {remaining} keys in {bucket}"
                );
                break;
            }
            let next = (
                page.next_key_marker().map(str::to_owned),
                page.next_version_id_marker().map(str::to_owned),
            );
            ensure!(
                next.0.is_some() && next != markers,
                "version listing did not advance in {bucket}"
            );
            markers = next;
        }
    }
    Ok(())
}

pub async fn create_buckets(client: &Client, dataset: &Dataset) -> Result<()> {
    use aws_sdk_s3::types::{BucketLocationConstraint, CreateBucketConfiguration};

    let location = (dataset.region != "us-east-1").then(|| {
        CreateBucketConfiguration::builder()
            .location_constraint(BucketLocationConstraint::from(dataset.region.as_str()))
            .build()
    });
    for bucket in dataset.buckets() {
        client
            .create_bucket()
            .bucket(bucket)
            .set_create_bucket_configuration(location.clone())
            .send()
            .await
            .with_context(|| format!("create disposable bucket {bucket}"))?;
    }
    Ok(())
}

pub async fn clean(client: &Client, d: &Dataset, bypass_governance: bool) -> Result<()> {
    let prefix = d.prefix();
    let mut failures = Vec::new();
    for bucket in d.buckets() {
        let result = async {
            if d.managed_buckets
                && let Err(error) = client.head_bucket().bucket(bucket).send().await
            {
                if error
                    .raw_response()
                    .is_some_and(|r| r.status().as_u16() == 404)
                {
                    return Ok(());
                }
                return Err(error).context("check disposable bucket");
            }
            clean_bucket(client, bucket, &prefix, bypass_governance).await?;
            if d.managed_buckets
                && let Err(error) = client.delete_bucket().bucket(bucket).send().await
                && error
                    .raw_response()
                    .is_none_or(|r| r.status().as_u16() != 404)
            {
                return Err(error).context("delete disposable bucket");
            }
            Ok(())
        }
        .await;
        if let Err(error) = result {
            failures.push(format!("{bucket}: {error:#}"));
        }
    }
    ensure!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

async fn clean_bucket(
    client: &Client,
    bucket: &str,
    prefix: &str,
    bypass_governance: bool,
) -> Result<()> {
    use aws_sdk_s3::types::{Delete, ObjectIdentifier};

    let mut previous = None;
    loop {
        let page = client
            .list_multipart_uploads()
            .bucket(bucket)
            .prefix(prefix)
            .send()
            .await?;
        if page.uploads().is_empty() {
            break;
        }
        let first = page.uploads()[0].upload_id().context("missing upload ID")?;
        ensure!(
            previous.as_deref() != Some(first),
            "cleanup made no progress for upload {first}"
        );
        previous = Some(first.to_owned());
        for upload in page.uploads() {
            let key = upload.key().context("missing upload key")?;
            ensure!(key.starts_with(prefix), "server returned key outside run");
            client
                .abort_multipart_upload()
                .bucket(bucket)
                .key(key)
                .upload_id(upload.upload_id().context("missing upload ID")?)
                .send()
                .await?;
        }
    }
    if crate::is_directory_bucket(bucket) {
        return clean_directory_objects(client, bucket, prefix).await;
    }
    let mut previous = None;
    let mut batch_supported = true;
    loop {
        let page = client
            .list_object_versions()
            .bucket(bucket)
            .prefix(prefix)
            .max_keys(1000)
            .send()
            .await?;
        let versions = page
            .versions()
            .iter()
            .map(|v| (v.key(), v.version_id()))
            .chain(
                page.delete_markers()
                    .iter()
                    .map(|v| (v.key(), v.version_id())),
            );
        let objects: Vec<_> = versions
            .map(|(key, version)| {
                let key = key.context("listing missing key")?;
                ensure!(key.starts_with(prefix), "server returned key outside run");
                Ok(ObjectIdentifier::builder()
                    .key(key)
                    .version_id(version.context("listing missing version")?)
                    .build()?)
            })
            .collect::<Result<_>>()?;
        let Some(first) = objects.first() else {
            break;
        };
        ensure!(
            previous.as_ref() != Some(first),
            "cleanup made no progress for {}",
            first.key()
        );
        previous = Some(first.clone());
        ensure!(
            objects.len() <= 1000,
            "version list exceeded the requested page size"
        );
        if batch_supported {
            let result = client
                .delete_objects()
                .bucket(bucket)
                .delete(
                    Delete::builder()
                        .set_objects(Some(objects.clone()))
                        .quiet(true)
                        .build()?,
                )
                .set_bypass_governance_retention(bypass_governance.then_some(true))
                .send()
                .await;
            match result {
                Ok(response) => {
                    if let Some(error) = response.errors().first() {
                        anyhow::bail!(
                            "delete {}: {}: {}",
                            error.key().unwrap_or("object version"),
                            error.code().unwrap_or("unknown error"),
                            error.message().unwrap_or_default()
                        );
                    }
                    continue;
                }
                Err(error)
                    if error.code() == Some("NotImplemented")
                        || error
                            .raw_response()
                            .is_some_and(|r| r.status().as_u16() == 501) =>
                {
                    batch_supported = false;
                }
                Err(error) => return Err(error).context("delete object versions"),
            }
        }
        for object in objects {
            client
                .delete_object()
                .bucket(bucket)
                .key(object.key)
                .set_version_id(object.version_id)
                .set_bypass_governance_retention(bypass_governance.then_some(true))
                .send()
                .await?;
        }
    }
    Ok(())
}

async fn clean_directory_objects(client: &Client, bucket: &str, prefix: &str) -> Result<()> {
    let mut previous = None;
    loop {
        let page = client
            .list_objects_v2()
            .bucket(bucket)
            .prefix(prefix)
            .send()
            .await?;
        let Some(first) = page.contents().first() else {
            return Ok(());
        };
        let first = first.key().context("listing missing key")?;
        ensure!(
            previous.as_deref() != Some(first),
            "cleanup made no progress for {first}"
        );
        previous = Some(first.to_owned());
        for object in page.contents() {
            let key = object.key().context("listing missing key")?;
            ensure!(key.starts_with(prefix), "server returned key outside run");
            client
                .delete_object()
                .bucket(bucket)
                .key(key)
                .send()
                .await?;
        }
    }
}
