---
title: Operations
description: Every bench command, what it measures and what the server must support.
---

Run these as `s3anvil bench OPERATION RUN`. The ones that create a run take dataset options instead.
`s3anvil bench OPERATION --help` lists every flag.

## Everyday operations

| Operation | What it does |
|---|---|
| `put` | Creates a run and uploads its objects |
| `get` | Downloads objects and verifies every byte |
| `stat` | HEAD |
| `range` | Reads `--byte-range 0-399`, random 100-byte slices with `0-399/100`, or `--random-range` |
| `list` | Looks up one key per request |
| `list-scan` | Pages through the whole prefix and checks every key and size |
| `copy` | Copies on the server. `--copy-to-bucket N` copies between the run's buckets |
| `delete` | Deletes the run's objects. `--delete-batch-size 1000` uses DeleteObjects |
| `mixed` | A weighted mix of the above. See [mixed load](../load/#mixed-load) |

### Fresh writes

`bench put --fresh-keys --duration 60` uploads new keys for a minute. Without it, a timed PUT
overwrites the same keys. `--post` uploads through signed browser forms.

### Parallel ranges

`bench get RUN --range-concurrency 4` fetches each object as four ranges at once, the way download
managers do.

## Multipart

```sh
s3anvil bench multipart-put --bucket bench --objects 20 --size 104857600 --part-size 8388608
s3anvil bench multipart RUN --requests 1000
```

`multipart` reads single parts. Parts are 8 MiB by default. `--min-part-size` varies their size and
`--part-concurrency` uploads several parts of an object at once. Summaries count whole objects and
report part latency under `upload_parts`.

## Versions, locks and tags

| Operation | Needs | What it does |
|---|---|---|
| `versioned-mixed` | Versioned bucket | GET, HEAD, PUT and DELETE on specific versions. `--seed-versions N` starts with N per key |
| `list-scan --list-versions N` | Versioned bucket | Checks that every key has exactly N versions |
| `versioned` | Versioned bucket | Checks that versions are created, read and deleted correctly |
| `retention` | Object Lock | Sets governance retention for 60 seconds. `--retention-versions N` covers older versions |
| `tagging` | | Sets and reads object tags |
| `acl-get`, `acl-put` | ACLs enabled | Object ACLs. `--acl private`, `bucket-owner-read` or `bucket-owner-full-control` |
| `bucket-acl-get` | | Reads bucket ACLs |
| `bucket-tagging` | `--managed-buckets` | Tags the run's throwaway buckets |

After `retention`, wait for the lock to expire or use `clean RUN --bypass-governance`.

## Correctness probes

`atomic`, `conditional`, `metadata` and `multi-delete` check behavior while they measure. See
[check correctness](../../guides/correctness/).

`options` checks CORS. Save `--cors-origin https://app.example` when you create the run.

## Archive storage

```sh
s3anvil bench put --bucket archive --archive-class glacier --objects 10
s3anvil bench restore RUN --restore-days 3 --restore-tier bulk --restore-wait 600
```

Without `--restore-wait`, `restore` measures only how fast the server accepts the request.

## S3 Select

```sh
s3anvil discover --bucket data --prefix csv/ --select-query 'SELECT * FROM S3Object' --select-input csv-header
s3anvil bench select RUN
```

Input can be `csv-header` or plain CSV, `json-lines` or `json-document`. `--select-output json` changes
the output. `--select-sha256` checks that every object returns exactly the same bytes.

## MinIO extensions

These work on MinIO-compatible servers.

| Operation | What it does |
|---|---|
| `zip-prepare`, `zip-get` | Reads members of a ZIP archive on the server |
| `snowball` | Uploads a tar that the server unpacks |
| `fanout` | Uploads one body to many keys |
| `batch-get` | Verifies the objects that `snowball` or `fanout` created |

`--objects` counts archives or batches, and `--batch-size` the members in each.

`s3anvil profile RUN --type cpu --duration 10 --output profile.zip` captures a server profile through
the MinIO admin API.

## S3 Express

`bench append RUN` creates a small object in a directory bucket, appends to it and verifies the whole
object. This hasn't been tested against live S3 Express yet. See
[known gaps](../../project/compatibility/).
