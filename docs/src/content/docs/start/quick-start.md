---
title: Quick start
description: Benchmark an S3 server, verify its data and clean up, in about two minutes.
---

You need the `s3anvil` binary ([install it](../install/)) and an S3 endpoint. If you don't have one
handy, start [objelith](https://painhardcore.github.io/objelith/) in Docker:

```sh
docker run -d -p 9000:9000 -e OBJELITH_ACCESS_KEY=admin \
  -e OBJELITH_SECRET_KEY=change-me-please ghcr.io/painhardcore/objelith
```

Credentials come from the usual AWS places: environment variables, profiles, SSO or instance roles.

```sh
export AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=change-me-please
```

## 1. Upload some objects

```sh
s3anvil bench put --endpoint http://127.0.0.1:9000 --managed-buckets 1 \
  --objects 2000 --size 65536 --concurrency 16
```

`--managed-buckets 1` creates a throwaway bucket. To use one you already have, pass `--bucket NAME`
instead. The first line printed is the run directory. Keep it, every other command needs it:

```sh
RUN=.s3anvil/01234567-89ab-cdef-0123-456789abcdef
```

## 2. Read them back

```sh
s3anvil bench get $RUN --duration 30 --concurrency 16 --key-order random
```

The summary is one line of JSON with operations per second, bytes, latency percentiles and error
counts. s3anvil compares every downloaded byte with what it uploaded. A wrong byte counts as a failure.

## 3. Try a realistic mix

```sh
s3anvil bench mixed $RUN --duration 30 --concurrency 16 \
  --mix get=45,stat=30,put=15,delete=10 --live-keys 10000
```

## 4. Look at the results

```sh
s3anvil serve $RUN
```

This opens a local page with every phase you ran. The same data is in JSON files in the run directory.

## 5. Clean up

```sh
s3anvil clean $RUN
```

`clean` deletes only what this run created, including old versions, unfinished uploads and the
throwaway bucket.

## Next

- [Compare two servers](../../guides/compare-servers/)
- [Find the highest load a server can sustain](../../guides/find-the-limit/)
- [Fail a build when storage gets slower](../../guides/ci/)
