use crate::{Dataset, Load, NewRun, engine, init_run, standard_dataset};
use anyhow::{Context, Result, ensure};
use aws_sdk_s3::{Client, primitives::ByteStream};
use std::{
    fs::File,
    io::{Seek, SeekFrom, Write},
    path::Path,
    sync::Arc,
};
use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

fn key(dataset: &Dataset) -> String {
    format!("{}archive.zip", dataset.prefix())
}

pub async fn prepare(args: NewRun) -> Result<()> {
    ensure!(
        args.load == Load::default(),
        "zip-prepare only takes dataset settings"
    );
    anyhow::ensure!(
        !args.prefix_per_worker,
        "zip archives do not support worker prefixes"
    );
    let (mut dataset, output) = standard_dataset(args, None).await?;
    configure(&mut dataset)?;
    let (run, _lock) = init_run(&output, &dataset)?;
    let client = dataset.client().await?;
    if dataset.managed_buckets {
        engine::create_buckets(&client, &dataset).await?;
    }
    upload(&client, &dataset, &run).await
}

pub fn max_archive_bytes(d: &Dataset) -> u64 {
    d.objects
        .div_ceil(d.bucket_count() as u64)
        .saturating_mul(d.size as u64 + 256)
        .saturating_add(128)
}

pub fn configure(dataset: &mut Dataset) -> Result<()> {
    dataset.zip = true;
    dataset.validate()?;
    ensure!(
        max_archive_bytes(dataset) < 5 * 1024 * 1024 * 1024,
        "an archive must fit in one 5 GiB S3 PUT"
    );
    Ok(())
}

pub async fn upload(client: &Client, dataset: &Dataset, run: &Path) -> Result<()> {
    let dataset = Arc::new(dataset.clone());
    let key = key(&dataset);
    for (offset, bucket) in dataset.buckets().enumerate() {
        let directory = run.to_owned();
        let data = dataset.clone();
        let file =
            tokio::task::spawn_blocking(move || archive(&directory, &data, offset)).await??;
        let stream = ByteStream::read_from()
            .file(tokio::fs::File::from_std(file))
            .build()
            .await?;
        client
            .put_object()
            .bucket(bucket)
            .key(&key)
            .content_type("application/zip")
            .body(stream)
            .send()
            .await
            .with_context(|| format!("upload {bucket}/{key}"))?;
    }
    Ok(())
}

fn archive(directory: &Path, dataset: &Dataset, offset: usize) -> Result<File> {
    let mut zip = ZipWriter::new(tempfile::tempfile_in(directory)?);
    let options = SimpleFileOptions::default().compression_method(CompressionMethod::Stored);
    let mut payload = Vec::new();
    for n in (offset as u64..dataset.objects).step_by(dataset.bucket_count()) {
        zip.start_file(format!("{n:016x}"), options)?;
        payload.resize(dataset.size_for(n), 0);
        dataset.randomize_payload(dataset.seed ^ n, &mut payload);
        zip.write_all(&payload)?;
    }
    let mut file = zip.finish()?;
    file.seek(SeekFrom::Start(0))?;
    Ok(file)
}

pub async fn get(client: &Client, dataset: &Dataset, n: u64, size_only: bool) -> Result<u64> {
    let member = format!("{}/{n:016x}", key(dataset));
    let size = dataset.size_for(n);
    let response = client
        .get_object()
        .bucket(dataset.bucket_for(n))
        .key(&member)
        .customize()
        .mutate_request(|request| {
            request.headers_mut().insert("x-minio-extract", "true");
        })
        .send()
        .await
        .with_context(|| format!("read ZIP member {member}"))?;
    ensure!(
        response.content_length() == Some(size as i64),
        "wrong ZIP member length for {member}"
    );
    crate::batch::check_body(
        dataset,
        response.body,
        size,
        (!size_only).then_some(dataset.seed ^ n),
    )
    .await
    .with_context(|| format!("ZIP member {member}"))
}
