---
title: How runs work
description: What a run directory holds, what s3anvil writes to your bucket, and how cleanup stays safe.
---

## A run is a prefix and a directory

`bench put` creates a run. In the bucket, a run is one random prefix that holds all its objects. On
disk, it is a directory under `.s3anvil/` with a manifest and one result file per phase.

The manifest records the endpoint, bucket, object count, sizes and seed. Later commands read it, so
you never repeat those flags. It holds no credentials.

Use one controlling process per run directory.

## It only deletes what it created

s3anvil never empties a bucket. `clean` works inside the run's prefix. It removes objects, old
versions, delete markers and unfinished uploads there, and nothing else. If an interrupted run leaves
objects behind, run `clean` with the same directory.

Some commands, such as `replay` and `model`, start a new run in the same bucket. A throwaway bucket is
deleted with the run that created it, once nothing else is left inside.

To benchmark data you already have, use [`discover`](../../reference/datasets/#existing-data). Those
runs are read-only.

## It checks the data

Object contents come from the seed in the manifest, so s3anvil can recompute any byte of any object.
Reads compare every byte by default. `s3anvil test RUN` reads the whole dataset once and checks it.

Checking costs some CPU. Pass `--size-only` to check just the length when you want maximum load.

## What the counts mean

Every summary accounts for every operation:

| Count | Meaning |
|---|---|
| `scheduled` | Operations the phase planned |
| `started`, `completed` | Operations sent and finished |
| `successful`, `failed` | Finished with or without an error or wrong data |
| `missed` | With `--rate`, arrivals skipped because the worker was still busy |
| `cancelled` | Stopped by Ctrl-C or a limit |
| `retried` | Extra attempts, only with `--read-retries` |

S3 calls are not retried unless you ask, so errors show up instead of turning into latency.

The first Ctrl-C stops new work, saves the partial result and exits nonzero. The second exits at once.
If the disk is full, the command still prints the summary and then fails.

## Before you share results

Reports and traces hide credentials and signed URLs. They keep bucket names and object keys. Check
them before you publish.
