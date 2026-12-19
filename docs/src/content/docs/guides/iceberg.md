---
title: Benchmark an Iceberg catalog
description: Measure catalog reads, commits, snapshot appends, views and scan planning over Iceberg REST.
---

Set `ICEBERG_TOKEN`, or both `ICEBERG_CLIENT_ID` and `ICEBERG_CLIENT_SECRET`. For objelith, those are
the S3 access key and secret key. The warehouse bucket must exist.

```sh
RUN=$(s3anvil iceberg prepare --endpoint http://127.0.0.1:9000/_iceberg \
  --warehouse s3://bench --tables 32 | head -n 1)
s3anvil iceberg catalog-read $RUN --duration 30
s3anvil iceberg catalog-commits $RUN --requests 100 --concurrency 1
s3anvil iceberg catalog-mixed $RUN --duration 30 --concurrency 1
s3anvil clean $RUN
```

Catalogs reject a commit when another one changed the same table first. These count as failures, so use
one worker for `catalog-commits` and `catalog-mixed` unless you want to measure conflicts.

| Command | Measures |
|---|---|
| `catalog-read` | Listing, loading and checking namespaces and tables |
| `catalog-commits` | Table property updates |
| `catalog-mixed` | Four reads for each commit |
| `catalog-append` | Writing Parquet files and committing a snapshot |
| `catalog-plan` | Server-side scan planning |
| `catalog-views`, `catalog-view-commits` | Views. Prepare the run with `--views` |

## Append data

Appends write to the warehouse, so `prepare` also needs its S3 endpoint:

```sh
s3anvil iceberg prepare --endpoint http://127.0.0.1:9000/_iceberg --warehouse s3://bench \
  --data-endpoint http://127.0.0.1:9000 --tables 8
s3anvil iceberg catalog-append $RUN --duration 30 --concurrency 1 \
  --rows-per-file 1024 --files-per-commit 2
```

A commit conflict is retried up to three times with the same Parquet files. Change that with
`--commit-retries`.

## Views and scan planning

These need a catalog that supports them. objelith doesn't support scan planning. Run `catalog-append`
before `catalog-plan`, so there are files to plan.

## Clean up

`clean` asks the catalog to purge the run's tables, then drops the namespace. Catalogs differ in what
a purge deletes. objelith also removes files left by failed commits.
