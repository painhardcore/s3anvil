---
title: Run COSBench workloads
description: Run COSBench XML with s3anvil, the original CLI or your existing Java drivers.
---

```sh
s3anvil run-cosbench workload.xml --endpoint http://127.0.0.1:9000
```

This runs the S3 stages of a COSBench file: init, prepare, read, write, list, delete, cleanup and
dispose. It uses throwaway buckets and your AWS credentials. Add `--agent local` or
`--agent user@host` to spread the load.

## What it understands

| Setting | Support |
|---|---|
| Selectors | `c(n)`, `u(a,b)`, `s(a,b)` and `h(a\|b\|weight,...)` |
| Sizes | Decimal units, so `c(1)KB` is 1,000 bytes |
| Stop conditions | `runtime`, `totalOps`, `totalBytes`, with `rampup` and `rampdown` |
| Delays | Delay stages and `closuredelay`. Delays after the last measurement are skipped |
| `hashcheck` | Accepted. s3anvil always verifies payloads |
| `<storage>` | Stages and works must repeat the workload's storage exactly |

Histogram selectors include the upper cutoff in each band, as COSBench does. Object sizes stay fixed
per key so reads can be verified. Only requests that start and finish inside `runtime` count, but
errors during ramps still fail the run. With `totalOps` and `totalBytes`, s3anvil divides the limit by
the worker count. `totalBytes` needs fixed, nonempty sizes.

## Keep using `cli.sh`

```sh
s3anvil serve-cosbench --endpoint http://127.0.0.1:9000
```

The original `cli.sh` can now `submit`, `info` and `cancel` on port 19088, one workload at a time.

## Keep using Java drivers

```sh
s3anvil run-cosbench workload.xml --endpoint http://127.0.0.1:9000 \
  --driver http://127.0.0.1:18088/driver
```

s3anvil takes the controller's place and sends the work to your drivers. The messages contain
credentials, so drivers on other hosts need HTTPS.
